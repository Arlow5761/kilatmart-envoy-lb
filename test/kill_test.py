#!/usr/bin/env python3
"""Kill test for the orders 2PC.

Places many orders at once while one inventory replica is frozen, SIGKILLs the
orders service mid-flight, restarts it, waits for the reconciler, then checks
that both databases agree and stock adds up.

Needs only Python 3 and Docker Compose. Run from anywhere:

    test/kill_test.py                # reset the stack and run
    test/kill_test.py --no-reset     # reuse the running stack
    test/kill_test.py --help

WARNING: without --no-reset this runs `docker compose down -v`, wiping the
stack's databases.
"""

import argparse
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
START = time.monotonic()


def log(msg):
    print(f"[{time.monotonic() - START:6.1f}s] {msg}", flush=True)


def load_env():
    env = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    env.update(os.environ)
    return env


ENV = load_env()


def compose(*args, check=True, quiet=True):
    out = subprocess.DEVNULL if quiet else None
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=check, stdout=out, stderr=out)


def psql(service, user, db, sql):
    res = subprocess.run(
        ["docker", "compose", "exec", "-T", service, "psql", "-U", user, "-d", db, "-AtF", "\t", "-c", sql],
        cwd=ROOT, check=True, capture_output=True, text=True,
    )
    return [line.split("\t") for line in res.stdout.splitlines() if line]


def orders_db(sql):
    return psql("ordersdb", ENV.get("ORDERS_DB_USER", "orders_service"), ENV.get("ORDERS_DB_DATABASE", "orders"), sql)


def inventory_db(sql):
    return psql("inventorydb", ENV.get("INVENTORY_DB_USER", "inventory_service"), ENV.get("INVENTORY_DB_DATABASE", "inventory"), sql)


def http(method, url, body=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, None


def wait_for(desc, fn, timeout=90):
    log(f"waiting for {desc}...")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if fn():
                return
        except Exception:
            pass
        time.sleep(1)
    sys.exit(f"timed out waiting for {desc}")


def envoy_hosts_healthy(admin):
    with urllib.request.urlopen(f"{admin}/clusters", timeout=2) as resp:
        flags = [l for l in resp.read().decode().splitlines() if "::health_flags::" in l]
    return len(flags) == 2 and all(l.endswith("::healthy") for l in flags)


def status_counts(product):
    orders = Counter({s: int(n) for s, n in orders_db(f"SELECT status, count(*) FROM orders WHERE product_id = '{product}' GROUP BY 1")})
    res = Counter({s: int(n) for s, n in inventory_db(f"SELECT status, count(*) FROM reservations WHERE product_id = '{product}' GROUP BY 1")})
    return orders, res


def fmt(c):
    return " ".join(f"{k}={v}" for k, v in sorted(c.items())) or "-"


def run_load(args, product):
    results = Counter()
    lock = threading.Lock()
    done = threading.Event()

    def place():
        try:
            code, _ = http("POST", f"{args.orders_url}/orders",
                           {"dedupId": str(uuid.uuid4()), "productId": product, "quantity": 1})
            key = str(code)
        except Exception:
            key = "conn-error"
        with lock:
            results[key] += 1

    def progress():
        while not done.wait(0.5):
            with lock:
                finished = sum(results.values())
                log(f"load: {finished}/{args.orders} finished  {fmt(results)}")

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
    return results


def check(product, stock):
    orders = dict(orders_db(f"SELECT id, status FROM orders WHERE product_id = '{product}'"))
    res = dict(inventory_db(f"SELECT order_id, status FROM reservations WHERE product_id = '{product}'"))
    final_stock = int(inventory_db(f"SELECT stock FROM products WHERE id = '{product}'")[0][0])

    problems = []
    for oid, status in orders.items():
        r = res.get(oid)
        if status == "placed" and r != "committed":
            problems.append(f"order {oid} placed but reservation is {r}")
        elif status == "aborted" and r not in ("aborted", None):
            problems.append(f"order {oid} aborted but reservation is {r}")
        elif status not in ("placed", "aborted"):
            problems.append(f"order {oid} unresolved ({status})")
    for oid, r in res.items():
        if oid not in orders:
            problems.append(f"reservation {oid} ({r}) has no order")

    placed = sum(s == "placed" for s in orders.values())
    if final_stock != stock - placed:
        problems.append(f"stock is {final_stock}, expected {stock} - {placed} placed = {stock - placed}")

    log(f"final: {len(orders)} orders, {placed} placed, stock {final_stock}")
    return problems


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--orders", type=int, default=60, help="concurrent orders to place (default 60)")
    p.add_argument("--stock", type=int, default=30, help="initial product stock (default 30)")
    p.add_argument("--kill-after", type=float, default=1.5, help="seconds into the load to kill orders (default 1.5)")
    p.add_argument("--no-freeze", action="store_true", help="don't pause inventory2 during the load")
    p.add_argument("--no-reset", action="store_true", help="reuse the running stack instead of recreating it")
    p.add_argument("--recovery-timeout", type=float, default=120, help="seconds to wait for the reconciler (default 120)")
    p.add_argument("--orders-url", default=f"http://127.0.0.1:{ENV.get('ORDERS_PORT', '8080')}")
    p.add_argument("--inventory-url", default=f"http://127.0.0.1:{ENV.get('INVENTORY_PORT', '8081')}")
    p.add_argument("--envoy-admin-url", default=f"http://127.0.0.1:{ENV.get('ENVOY_ADMIN_PORT', '9901')}")
    args = p.parse_args()

    if not args.no_reset:
        log("recreating stack (docker compose down -v && up --build)")
        compose("down", "-v")
        compose("up", "-d", "--build", "--wait", quiet=False)
    else:
        compose("start")
    wait_for("orders service", lambda: http("GET", f"{args.orders_url}/healthz", timeout=2)[0] == 200)
    wait_for("both inventory replicas healthy in envoy", lambda: envoy_hosts_healthy(args.envoy_admin_url))

    code, body = http("POST", f"{args.inventory_url}/products",
                      {"dedupId": str(uuid.uuid4()), "name": "kill-test", "description": "", "stock": args.stock})
    if code != 201:
        sys.exit(f"creating product failed: HTTP {code}")
    product = body["productId"]
    log(f"product {product} with stock {args.stock}")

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
    log("waiting for reconciler (commit orders finish right away, prepare orders abort after 30s)")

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

    problems = check(product, args.stock)
    if problems:
        for prob in problems:
            log(f"FAIL: {prob}")
        log(f"FAIL ({len(problems)} problems)")
        sys.exit(1)
    log("PASS: databases agree and stock adds up")


if __name__ == "__main__":
    main()
