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
import time
import uuid

from scenario import REPLICAS, Load, Monitor, PhaseStats, Report
from stack import check_consistency, compose, create_product, finish, log, prepare_stack

PHASES = ("steady", "outage", "recovery")

COMMON_EXPECTATIONS = [
    ("steady", "upstream_rq_retry", "==", 0),
    (None, "upstream_rq_retry_limit_exceeded", "==", 0),
    (None, "upstream_rq_retry_overflow", "==", 0),
]
EXPECTATIONS = {
    "kill": [
        ("outage", "upstream_cx_connect_fail", ">", 0),
        ("outage", "upstream_rq_retry", ">", 0),
        ("outage", "outlier_detection.ejections_enforced_total", ">", 0),
    ],
    "pause": [
        ("outage", "upstream_rq_per_try_timeout", ">", 0),
        ("outage", "upstream_rq_retry", ">", 0),
        ("outage", "outlier_detection.ejections_enforced_total", ">", 0),
    ],
    "stop": [],
}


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
    stock = 2 * int(args.rate * (args.steady + args.outage + args.recovery) + 10)
    product = create_product("failover-test", stock)

    load = Load(product, "ft-" + uuid.uuid4().hex[:6], args.rate, args.workers, "steady")
    monitor = Monitor(load)
    stats = PhaseStats()
    stats.begin("steady")
    log(f"=== steady: {args.rate:g} orders/s, request ids {load.run_id}-<phase>-<n>")
    load.start()
    monitor.start()
    try:
        time.sleep(args.steady)
        load.phase = "outage"
        stats.begin("outage")
        take_down(args.victim, args.mode)
        time.sleep(args.outage)
        load.phase = "recovery"
        stats.begin("recovery")
        bring_back(args.victim, args.mode)
        time.sleep(args.recovery)
    finally:
        if load.phase != "recovery":
            bring_back(args.victim, args.mode)
        log("stopping load, waiting for in-flight orders")
        load.stop()
        monitor.stop()
        stats.end()

    report = Report(load)
    report.print_phases(PHASES)
    report.print_traces("outage", args.traces)
    stats.print()
    print()

    problems = []
    failed = report.failed()
    if failed and not args.allow_failures:
        problems.append(f"{len(failed)} orders failed, e.g. {failed[0]['rid']} -> {failed[0]['status']}")
    if not (monitor.health_seen[args.victim] - {"healthy", "?"}):
        problems.append(f"envoy never marked {args.victim} unhealthy")
    if report.calls("recovery")[args.victim] == 0:
        problems.append(f"{args.victim} served no traffic after recovery")
    problems += stats.check(COMMON_EXPECTATIONS + EXPECTATIONS[args.mode])
    if stats.gauge_at_end("recovery", "membership_healthy") != 2:
        problems.append("envoy did not end with both replicas healthy")
    problems += check_consistency(product, stock)
    finish(problems)


if __name__ == "__main__":
    main()
