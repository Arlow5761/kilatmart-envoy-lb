#!/usr/bin/env python3
"""Kill test for the orders 2PC.

Places many orders at once while one inventory replica is frozen, SIGKILLs the
orders service mid-flight, restarts it, waits for the reconciler, then checks
that both databases agree and stock adds up.

    test/kill_test.py                # reset the stack and run
    test/kill_test.py --no-reset     # reuse the running stack

WARNING: without --no-reset this runs `docker compose down -v`, wiping the
stack's databases.
"""

import argparse
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from stack import (ORDERS_URL, check_consistency, compose, create_product, finish, fmt, http,
                   inventory_db, log, orders_db, prepare_stack)


def status_counts(product):
    orders = Counter({s: int(n) for s, n in orders_db(f"SELECT status, count(*) FROM orders WHERE product_id = '{product}' GROUP BY 1")})
    res = Counter({s: int(n) for s, n in inventory_db(f"SELECT status, count(*) FROM reservations WHERE product_id = '{product}' GROUP BY 1")})
    return orders, res


def run_load(args, product):
    results = Counter()
    lock = threading.Lock()
    done = threading.Event()

    def place():
        try:
            code, _, _ = http("POST", f"{ORDERS_URL}/orders",
                              {"dedupId": str(uuid.uuid4()), "productId": product, "quantity": 1})
            key = str(code)
        except Exception:
            key = "conn-error"
        with lock:
            results[key] += 1

    def progress():
        while not done.wait(0.5):
            with lock:
                log(f"load: {sum(results.values())}/{args.orders} finished  {fmt(results)}")

    threading.Thread(target=progress, daemon=True).start()
    pool = ThreadPoolExecutor(max_workers=args.orders)
    for _ in range(args.orders):
        pool.submit(place)

    time.sleep(args.kill_after)
    log("SIGKILL orders")
    compose("kill", "-s", "SIGKILL", "orders")

    pool.shutdown(wait=True)
    done.set()
    log(f"load finished: {fmt(results)}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--orders", type=int, default=60, help="concurrent orders to place (default 60)")
    p.add_argument("--stock", type=int, default=30, help="initial product stock (default 30)")
    p.add_argument("--kill-after", type=float, default=1.5, help="seconds into the load to kill orders (default 1.5)")
    p.add_argument("--no-freeze", action="store_true", help="don't pause inventory2 during the load")
    p.add_argument("--no-reset", action="store_true", help="reuse the running stack instead of recreating it")
    p.add_argument("--recovery-timeout", type=float, default=120, help="seconds to wait for the reconciler (default 120)")
    args = p.parse_args()

    prepare_stack(reset=not args.no_reset)
    product = create_product("kill-test", args.stock)

    frozen = False
    try:
        if not args.no_freeze:
            log("freezing inventory2 so requests pile up")
            compose("pause", "inventory2")
            frozen = True

        run_load(args, product)

        o, r = status_counts(product)
        log(f"after kill: orders [{fmt(o)}]  reservations [{fmt(r)}]")
    finally:
        if frozen:
            log("unfreezing inventory2")
            compose("unpause", "inventory2", check=False)

    log("restarting orders")
    compose("start", "orders")
    log("waiting for reconciler (prepare orders are aborted on restart, commit orders finish)")

    deadline = time.monotonic() + args.recovery_timeout
    while True:
        o, r = status_counts(product)
        unresolved = o["prepare"] + o["commit"] + o["aborting"]
        log(f"recovery: orders [{fmt(o)}]  reservations [{fmt(r)}]  unresolved={unresolved}")
        if unresolved == 0 and r["reserved"] == 0:
            break
        if time.monotonic() > deadline:
            log("recovery timed out")
            break
        time.sleep(2)

    finish(check_consistency(product, args.stock))


if __name__ == "__main__":
    main()
