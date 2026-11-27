#!/usr/bin/env python3
"""Total outage test: both inventory replicas fail at once.

Phases: steady -> outage (both frozen or killed) -> recovery. Checks that:
  - Envoy hits its limits as configured, via /stats: the retry budget sheds
    retries, it refuses to eject more than 50% of hosts, panic routing;
  - orders fails fast enough (bounded by Envoy's 10s route timeout) with a 5xx;
  - once inventory is back, retrying each failed order with its dedupId gives
    a definitive answer (placed, or rejected if the reconciler gave up on it),
    new orders succeed again, and both databases agree.

    test/outage_test.py                # freeze both replicas (requests hang)
    test/outage_test.py --mode kill    # SIGKILL both (no hosts at all)

WARNING: without --no-reset this runs `docker compose down -v`, wiping the
stack's databases.
"""

import argparse
import time
import uuid
from collections import Counter

from scenario import REPLICAS, Load, Monitor, PhaseStats, Report, percentile, place_order
from stack import check_consistency, compose, create_product, finish, fmt, log, orders_db, prepare_stack

PHASES = ("steady", "outage", "recovery")

COMMON_EXPECTATIONS = [
    ("steady", "upstream_rq_retry", "==", 0),
    ("outage", "upstream_rq_retry", ">", 0),
]
EXPECTATIONS = {
    "pause": [
        ("outage", "upstream_rq_per_try_timeout", ">", 0),
        # The retry budget sheds most retries when nothing is healthy, so
        # requests fail after one per-try timeout instead of a retry storm.
        ("outage", "upstream_rq_retry_overflow", ">", 0),
        # max_ejection_percent: 50 -> the second replica is never ejected.
        ("outage", "outlier_detection.ejections_overflow", ">", 0),
        # Both fail health checks -> Envoy routes to all hosts anyway.
        ("outage", "lb_healthy_panic", ">", 0),
    ],
    "kill": [
        ("outage", "upstream_cx_connect_fail", ">", 0),
        ("outage", "upstream_cx_none_healthy", ">", 0),
    ],
}

# Requests hang for up to Envoy's 10s route timeout; orders must answer soon after.
MAX_FAILURE_MS = 15000
SETTLE_SECONDS = 10


def take_down(mode):
    log(f"=== outage: {mode} both replicas")
    compose("pause" if mode == "pause" else "kill", *([] if mode == "pause" else ["-s", "SIGKILL"]), *REPLICAS)


def bring_back(mode):
    log("=== recovery: bring both replicas back")
    compose("unpause" if mode == "pause" else "start", *REPLICAS, check=False)


def unresolved(product):
    rows = orders_db(f"SELECT status, count(*) FROM orders WHERE product_id = '{product}' "
                     "AND status IN ('prepare', 'commit', 'aborting') GROUP BY 1")
    return Counter({s: int(n) for s, n in rows})


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=("pause", "kill"), default="pause")
    p.add_argument("--rate", type=float, default=10, help="orders per second (default 10)")
    p.add_argument("--workers", type=int, default=256, help="max concurrent orders (default 256)")
    p.add_argument("--steady", type=float, default=5, help="seconds before the outage (default 5)")
    p.add_argument("--outage", type=float, default=20, help="seconds both replicas stay down (default 20)")
    p.add_argument("--recovery", type=float, default=20, help="seconds after bringing them back (default 20)")
    p.add_argument("--no-reset", action="store_true", help="reuse the running stack instead of recreating it")
    args = p.parse_args()

    prepare_stack(reset=not args.no_reset)
    stock = 2 * int(args.rate * (args.steady + args.outage + args.recovery) + 10)
    product = create_product("outage-test", stock)

    load = Load(product, "ot-" + uuid.uuid4().hex[:6], args.rate, args.workers, "steady")
    monitor = Monitor(load)
    stats = PhaseStats()
    stats.begin("steady")
    log(f"=== steady: {args.rate:g} orders/s, request ids {load.run_id}-<phase>-<n>")
    load.start()
    monitor.start()
    recovered_at = None
    try:
        time.sleep(args.steady)
        load.phase = "outage"
        stats.begin("outage")
        take_down(args.mode)
        time.sleep(args.outage)
    finally:
        load.phase = "recovery"
        stats.begin("recovery")
        bring_back(args.mode)
        recovered_at = time.monotonic()
    try:
        time.sleep(args.recovery)
    finally:
        log("stopping load, waiting for in-flight orders")
        load.stop()
        monitor.stop()
        stats.end()

    report = Report(load)
    report.print_phases(PHASES)
    stats.print()

    problems = []
    failed = report.failed()
    outage_failed = [r for r in report.by_phase["outage"] if r["status"] != 201]
    print()
    print(f"client view: {len(outage_failed)}/{len(report.by_phase['outage'])} outage orders failed "
          f"({fmt(Counter(str(r['status']) for r in outage_failed))}), "
          f"p50 {percentile([r['ms'] for r in outage_failed], .5):.0f}ms, "
          f"max {max((r['ms'] for r in outage_failed), default=0):.0f}ms to fail")

    if not outage_failed:
        problems.append("no orders failed during the outage; did it happen?")
    slow = [r for r in failed if r["ms"] > MAX_FAILURE_MS]
    if slow:
        problems.append(f"{len(slow)} orders took over {MAX_FAILURE_MS}ms to fail, e.g. {slow[0]['rid']} {slow[0]['ms']:.0f}ms")
    not_5xx = [r for r in failed if not (isinstance(r["status"], int) and 500 <= r["status"] < 600)]
    if not_5xx:
        problems.append(f"{len(not_5xx)} failed orders got a non-5xx answer, e.g. {not_5xx[0]['rid']} -> {not_5xx[0]['status']}")
    late = [r for r in failed if r["submitted"] > recovered_at + SETTLE_SECONDS]
    if late:
        problems.append(f"{len(late)} orders failed more than {SETTLE_SECONDS}s after recovery, e.g. {late[0]['rid']}")

    log(f"retrying {len(failed)} failed orders with their dedupIds")
    retried = Counter()
    for r in failed:
        code = place_order(product, r["dedup"], r["rid"] + "-retry")
        retried[str(code)] += 1
        if code not in (201, 409):
            problems.append(f"retry of {r['rid']} got {code}, expected 201 (placed) or 409 (rejected)")
    log(f"retries: {fmt(retried)} (409 = the reconciler had already aborted the order)")

    deadline = time.monotonic() + 60
    while (left := unresolved(product)) and time.monotonic() < deadline:
        log(f"waiting for reconciler: {fmt(left)}")
        time.sleep(2)

    problems += stats.check(COMMON_EXPECTATIONS + EXPECTATIONS[args.mode])
    if stats.gauge_at_end("recovery", "membership_healthy") != 2:
        problems.append("envoy did not end with both replicas healthy")
    problems += check_consistency(product, stock)
    finish(problems)


if __name__ == "__main__":
    main()
