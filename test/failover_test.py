#!/usr/bin/env python3
"""Failover test: one inventory replica goes down under steady order load.

Phases: steady (both replicas up) -> outage (victim killed, stopped or
frozen) -> recovery (victim back). While running it prints, every second, the
order results and each replica's traffic and health as Envoy sees it.

Every order carries an X-Request-Id that orders forwards to inventory, so
afterwards the script reads the Envoy and inventory logs and prints, per
phase, which replica served the calls, plus full traces of the slowest
outage requests (each Envoy attempt and which replica handled it).

    test/failover_test.py                    # kill inventory1
    test/failover_test.py --mode pause       # freeze it instead (timeouts)
    test/failover_test.py --victim inventory2 --outage 20

WARNING: without --no-reset this runs `docker compose down -v`, wiping the
stack's databases.
"""

import argparse
import statistics
import threading
import time
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor

from stack import (ORDERS_URL, check_consistency, compose, create_product, envoy_hosts, finish, fmt, http,
                   json_logs, log, prepare_stack)

REPLICAS = ("inventory1", "inventory2")
PHASES = ("steady", "outage", "recovery")


class Load:
    """Places orders at a fixed rate and records each result."""

    def __init__(self, args, product, run_id):
        self.args, self.product, self.run_id = args, product, run_id
        self.phase = "steady"
        self.results = []
        self.lock = threading.Lock()
        self.stopped = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=args.workers)
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        self.stopped.set()
        self.thread.join()
        self.pool.shutdown(wait=True)

    def _run(self):
        n = 0
        interval = 1 / self.args.rate
        next_at = time.monotonic()
        while not self.stopped.is_set():
            n += 1
            self.pool.submit(self._place, f"{self.run_id}-{self.phase}-{n}", self.phase)
            next_at += interval
            time.sleep(max(0, next_at - time.monotonic()))

    def _place(self, rid, phase):
        start = time.monotonic()
        try:
            code, _, _ = http("POST", f"{ORDERS_URL}/orders",
                              {"dedupId": str(uuid.uuid4()), "productId": self.product, "quantity": 1},
                              headers={"X-Request-Id": rid})
        except Exception:
            code = "conn-error"
        result = {"rid": rid, "phase": phase, "status": code, "ms": (time.monotonic() - start) * 1000,
                  "done_at": time.monotonic()}
        with self.lock:
            self.results.append(result)


class Monitor:
    """Prints order results and Envoy's per-replica stats every second."""

    STATS = ("rq_success", "rq_error", "rq_timeout", "cx_connect_fail")

    def __init__(self, load):
        self.load = load
        self.stopped = threading.Event()
        self.health_seen = defaultdict(set)  # replica -> health flags observed
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        self.stopped.set()
        self.thread.join()

    def _run(self):
        try:
            prev = envoy_hosts()
        except Exception:
            prev = {}
        seen = 0
        while not self.stopped.wait(1):
            with self.load.lock:
                fresh = self.load.results[seen:]
                seen = len(self.load.results)
            ok = sum(r["status"] == 201 for r in fresh)
            parts = [f"{self.load.phase:<8} orders ok+{ok:<3} fail+{len(fresh) - ok:<3}"]
            try:
                hosts = envoy_hosts()
            except Exception:
                hosts = {}
            for name in REPLICAS:
                if name not in hosts:
                    # Docker drops a dead container from DNS, so Envoy removes the host.
                    self.health_seen[name].add("removed")
                    prev.pop(name, None)
                    parts.append(f"{name} [removed from DNS]")
                    continue
                stats = hosts[name]
                health = stats.get("health_flags", "?")
                self.health_seen[name].add(health)
                base = prev.get(name, {k: 0 for k in self.STATS})
                d = {k: int(stats.get(k, 0)) - int(base.get(k, 0)) for k in self.STATS}
                parts.append(f"{name} [{health}] ok+{d['rq_success']} err+{d['rq_error']} "
                             f"timeout+{d['rq_timeout']} cxfail+{d['cx_connect_fail']}")
                prev[name] = stats
            log(" | ".join(parts))


def take_down(victim, mode):
    log(f"=== outage: {mode} {victim}")
    if mode == "kill":
        compose("kill", "-s", "SIGKILL", victim)
    elif mode == "stop":
        compose("stop", victim)
    else:
        compose("pause", victim)


def bring_back(victim, mode):
    log(f"=== recovery: bring {victim} back")
    if mode == "pause":
        compose("unpause", victim, check=False)
    else:
        compose("start", victim, check=False)


def percentile(values, pct):
    if not values:
        return 0
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * pct))]


def analyse(args, load, run_id, monitor):
    log("collecting logs")
    time.sleep(1)
    logs = json_logs("envoy", *REPLICAS)

    envoy = defaultdict(list)
    for e in logs["envoy"]:
        if str(e.get("request_id", "")).startswith(run_id):
            envoy[e["request_id"]].append(e)
    served = defaultdict(list)
    for svc in REPLICAS:
        for e in logs[svc]:
            if e.get("msg") == "request" and str(e.get("request_id", "")).startswith(run_id):
                served[e["request_id"]].append(e)

    print()
    print(f"{'phase':<9} {'orders':>6} {'ok':>5} {'fail':>5} {'p50 ms':>7} {'p99 ms':>7} {'max ms':>7} "
          f"{'inventory1':>10} {'inventory2':>10} {'retried':>8}")
    by_phase = defaultdict(list)
    for r in load.results:
        by_phase[r["phase"]].append(r)
    calls = {}
    for phase in PHASES:
        rs = by_phase[phase]
        ok = [r for r in rs if r["status"] == 201]
        lat = [r["ms"] for r in rs]
        replica_calls = Counter(e["instance"] for r in rs for e in served[r["rid"]])
        retried = sum(1 for r in rs for e in envoy[r["rid"]] if int(e.get("attempts") or 1) > 1)
        calls[phase] = replica_calls
        print(f"{phase:<9} {len(rs):>6} {len(ok):>5} {len(rs) - len(ok):>5} {percentile(lat, .5):>7.0f} "
              f"{percentile(lat, .99):>7.0f} {max(lat, default=0):>7.0f} "
              f"{replica_calls['inventory1']:>10} {replica_calls['inventory2']:>10} {retried:>8}")
    print("(inventory columns: calls that reached each replica, 2 per order; retried: calls Envoy had to retry)")

    outage = sorted(by_phase["outage"], key=lambda r: -r["ms"])[:args.traces]
    for r in outage:
        print()
        print(f"trace {r['rid']}  client got {r['status']} in {r['ms']:.0f}ms")
        for e in sorted(envoy[r["rid"]], key=lambda e: e.get("time", "")):
            action = e["path"].rsplit("/", 1)[-1]
            failure = e.get("failure") or ""
            print(f"  envoy  {e['method']:<6} {action:<8} -> {e.get('upstream') or '-':<10} status={e['status']} "
                  f"attempts={e.get('attempts')} flags={e.get('flags')} {e.get('duration_ms')}ms"
                  + (f" failure={failure}" if failure and failure != "-" else ""))
            hits = {str(s.get("attempt")): s for s in served[r["rid"]]
                    if s["path"] == e["path"] and s["method"] == e["method"]}
            for n in range(1, int(e.get("attempts") or 1) + 1):
                s = hits.get(str(n))
                final = n == int(e.get("attempts") or 1)
                if s:
                    note = "" if final else " (Envoy had already given up on this attempt)"
                    print(f"         attempt {n}: handled by {s['instance']}, status={s['status']} {s['duration_ms']}ms{note}")
                else:
                    print(f"         attempt {n}: reached no replica (connect failure or timeout)")

    print()
    problems = []
    failed = [r for r in load.results if r["status"] != 201]
    if failed and not args.allow_failures:
        problems.append(f"{len(failed)} orders failed, e.g. {failed[0]['rid']} -> {failed[0]['status']}")
    if not (monitor.health_seen[args.victim] - {"healthy", "?"}):
        problems.append(f"envoy never marked {args.victim} unhealthy")
    if calls["recovery"][args.victim] == 0:
        problems.append(f"{args.victim} served no traffic after recovery")
    return problems


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--victim", choices=REPLICAS, default="inventory1")
    p.add_argument("--mode", choices=("kill", "stop", "pause"), default="kill",
                   help="kill = SIGKILL, stop = graceful shutdown, pause = freeze (requests hang)")
    p.add_argument("--rate", type=float, default=10, help="orders per second (default 10)")
    p.add_argument("--workers", type=int, default=32, help="max concurrent orders (default 32)")
    p.add_argument("--steady", type=float, default=5, help="seconds before the outage (default 5)")
    p.add_argument("--outage", type=float, default=15, help="seconds the victim stays down (default 15)")
    p.add_argument("--recovery", type=float, default=15, help="seconds after bringing it back (default 15)")
    p.add_argument("--traces", type=int, default=3, help="slowest outage requests to trace (default 3)")
    p.add_argument("--allow-failures", action="store_true", help="don't fail the test on failed orders")
    p.add_argument("--no-reset", action="store_true", help="reuse the running stack instead of recreating it")
    args = p.parse_args()

    prepare_stack(reset=not args.no_reset)
    total = int(args.rate * (args.steady + args.outage + args.recovery)) + 10
    stock = total * 2
    product = create_product("failover-test", stock)
    run_id = "ft-" + uuid.uuid4().hex[:6]

    load = Load(args, product, run_id)
    monitor = Monitor(load)
    log(f"=== steady: {args.rate:g} orders/s, request ids {run_id}-<phase>-<n>")
    load.start()
    monitor.start()
    try:
        time.sleep(args.steady)
        load.phase = "outage"
        take_down(args.victim, args.mode)
        time.sleep(args.outage)
        load.phase = "recovery"
        bring_back(args.victim, args.mode)
        time.sleep(args.recovery)
    finally:
        if load.phase != "recovery":
            bring_back(args.victim, args.mode)
        log("stopping load, waiting for in-flight orders")
        load.stop()
        monitor.stop()

    problems = analyse(args, load, run_id, monitor)
    problems += check_consistency(product, stock)
    finish(problems)


if __name__ == "__main__":
    main()
