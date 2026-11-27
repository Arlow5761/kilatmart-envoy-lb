#!/usr/bin/env python3
"""Degraded network test: one inventory replica gets a bad network link.

Phases: baseline -> degraded -> restored. The stack runs with the overlay in
test/toxiproxy, which routes Envoy's traffic to each replica through
Toxiproxy (a userspace TCP proxy), so this works on any Docker host without
kernel netem support. During the degraded phase, toxics are added to the
victim's link, affecting both requests and Envoy's health checks.

Prints the same live view as the failover test, then per-phase results, the
Envoy-observed latency of each replica, and traces of the slowest requests.

    test/degraded_test.py                       # +300ms +-50ms latency
    test/degraded_test.py --profile timeout     # slower than Envoy's per-try timeout
    test/degraded_test.py --profile blackhole   # connections hang, no responses
    test/degraded_test.py --latency 150 --jitter 150

WARNING: without --no-reset this runs `docker compose down -v`, wiping the
stack's databases.
"""

import argparse
import time
import uuid

from scenario import REPLICAS, Load, Monitor, PhaseStats, Report, percentile
from stack import ENV, ROOT, check_consistency, create_product, finish, http, log, prepare_stack, use_overlay

PHASES = ("baseline", "degraded", "restored")
TOXIPROXY_URL = f"http://127.0.0.1:{ENV.get('TOXIPROXY_PORT', '8474')}"
OVERLAY = ROOT / "test" / "toxiproxy"
PROXY_PORTS = {"inventory1": 18001, "inventory2": 18002}

# Toxics apply to the response direction (replica -> Envoy).
PROFILES = {
    "slow": [{"type": "latency", "attributes": {"latency": 300, "jitter": 50}}],
    "timeout": [{"type": "latency", "attributes": {"latency": 2500}}],
    "jittery": [{"type": "latency", "attributes": {"latency": 50, "jitter": 600}}],
    # Connections stay open but no data comes back.
    "blackhole": [{"type": "timeout", "attributes": {"timeout": 0}}],
}


# What Envoy should do: a slow replica is left alone; one that stops answering
# within the 2s per-try timeout is retried around and ejected.
COMMON_EXPECTATIONS = [
    ("baseline", "upstream_rq_retry", "==", 0),
    (None, "upstream_rq_retry_limit_exceeded", "==", 0),
    (None, "upstream_rq_retry_overflow", "==", 0),
]
LEFT_ALONE = [
    ("degraded", "upstream_rq_retry", "==", 0),
    ("degraded", "upstream_rq_per_try_timeout", "==", 0),
    ("degraded", "outlier_detection.ejections_enforced_total", "==", 0),
]
ROUTED_AROUND = [
    ("degraded", "upstream_rq_per_try_timeout", ">", 0),
    ("degraded", "upstream_rq_retry", ">", 0),
    ("degraded", "outlier_detection.ejections_enforced_total", ">", 0),
]
EXPECTATIONS = {"slow": LEFT_ALONE, "timeout": ROUTED_AROUND, "blackhole": ROUTED_AROUND, "jittery": []}


def describe(toxics):
    return ", ".join(f"{t['type']} {t['attributes']}" + (f" on {t['toxicity']:.0%} of connections" if "toxicity" in t else "")
                     for t in toxics)


def write_envoy_config():
    """The main Envoy config, with each replica's endpoint pointed at its proxy."""
    config = (ROOT / "config" / "envoy.yaml").read_text()
    for name, port in PROXY_PORTS.items():
        old = f"{{ address: {name}, port_value: 8080 }}"
        assert config.count(old) == 1, f"endpoint for {name} not found in config/envoy.yaml"
        config = config.replace(old, f"{{ address: toxiproxy, port_value: {port} }}")
    (OVERLAY / "envoy.generated.yaml").write_text(config)


class Toxiproxy:
    def __init__(self, victim):
        self.victim = victim

    def _call(self, method, path, body=None):
        code, payload, _ = http(method, f"{TOXIPROXY_URL}{path}", body, timeout=5)
        if code >= 300 and not (method == "DELETE" and code == 404):
            raise RuntimeError(f"toxiproxy {method} {path} -> HTTP {code}")
        return payload

    def apply(self, toxics):
        for i, toxic in enumerate(toxics):
            self._call("POST", f"/proxies/{self.victim}/toxics",
                       {"name": f"degraded{i}", "stream": "downstream", "toxicity": 1.0, **toxic})

    def clear(self):
        for name in REPLICAS:
            for toxic in self._call("GET", f"/proxies/{name}/toxics") or []:
                self._call("DELETE", f"/proxies/{name}/toxics/{toxic['name']}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--victim", choices=REPLICAS, default="inventory1")
    p.add_argument("--profile", choices=sorted(PROFILES), default="slow",
                   help="; ".join(f"{k}: {describe(v)}" for k, v in PROFILES.items()).replace("%", "%%"))
    p.add_argument("--latency", type=int, help="custom latency in ms, overrides --profile")
    p.add_argument("--jitter", type=int, default=0, help="jitter in ms for --latency")
    p.add_argument("--rate", type=float, default=10, help="orders per second (default 10)")
    p.add_argument("--workers", type=int, default=64, help="max concurrent orders (default 64)")
    p.add_argument("--baseline", type=float, default=5, help="seconds before degrading (default 5)")
    p.add_argument("--degraded", type=float, default=20, help="seconds degraded (default 20)")
    p.add_argument("--restored", type=float, default=10, help="seconds after restoring (default 10)")
    p.add_argument("--traces", type=int, default=3, help="slowest degraded requests to trace (default 3)")
    p.add_argument("--allow-failures", action="store_true", help="don't fail the test on failed orders")
    p.add_argument("--no-reset", action="store_true", help="reuse the stack's data instead of recreating it")
    args = p.parse_args()

    toxics = PROFILES[args.profile]
    expectations = COMMON_EXPECTATIONS + EXPECTATIONS[args.profile]
    if args.latency is not None:
        toxics = [{"type": "latency", "attributes": {"latency": args.latency, "jitter": args.jitter}}]
        worst = args.latency + args.jitter
        expectations = COMMON_EXPECTATIONS + (LEFT_ALONE if worst < 1500 else ROUTED_AROUND if args.latency > 2500 else [])

    write_envoy_config()
    use_overlay(OVERLAY / "compose.yaml")
    prepare_stack(reset=not args.no_reset)
    proxy = Toxiproxy(args.victim)
    proxy.clear()  # leftovers from an interrupted run

    stock = 2 * int(args.rate * (args.baseline + args.degraded + args.restored) + 10)
    product = create_product("degraded-test", stock)

    load = Load(product, "dt-" + uuid.uuid4().hex[:6], args.rate, args.workers, "baseline")
    monitor = Monitor(load)
    stats = PhaseStats()
    stats.begin("baseline")
    log(f"=== baseline: {args.rate:g} orders/s, request ids {load.run_id}-<phase>-<n>")
    load.start()
    monitor.start()
    try:
        time.sleep(args.baseline)
        load.phase = "degraded"
        time.sleep(0.3)  # let in-flight baseline orders finish so they aren't mislabelled
        stats.begin("degraded")
        log(f"=== degraded: {describe(toxics)} on {args.victim}'s link")
        proxy.apply(toxics)
        time.sleep(args.degraded)
    finally:
        load.phase = "restored"
        log("=== restored: toxics removed")
        proxy.clear()
        stats.begin("restored")
    try:
        time.sleep(args.restored)
    finally:
        log("stopping load, waiting for in-flight orders")
        load.stop()
        monitor.stop()
        stats.end()

    report = Report(load)
    report.print_phases(PHASES)
    report.print_replica_latency(PHASES)
    report.print_traces("degraded", args.traces)
    stats.print()
    print()

    problems = []
    failed = report.failed()
    if failed and not args.allow_failures:
        problems.append(f"{len(failed)} orders failed, e.g. {failed[0]['rid']} -> {failed[0]['status']}")
    base = percentile([r["ms"] for r in report.by_phase["baseline"]], .5)
    restored = percentile([r["ms"] for r in report.by_phase["restored"]], .5)
    if restored > max(3 * base, base + 50):
        problems.append(f"latency did not recover: p50 {restored:.0f}ms vs baseline {base:.0f}ms")
    problems += stats.check(expectations)
    problems += check_consistency(product, stock)
    finish(problems)


if __name__ == "__main__":
    main()
