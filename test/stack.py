"""Helpers shared by the test scripts: compose, psql, HTTP and log parsing."""

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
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
ORDERS_URL = f"http://127.0.0.1:{ENV.get('ORDERS_PORT', '8080')}"
INVENTORY_URL = f"http://127.0.0.1:{ENV.get('INVENTORY_PORT', '8081')}"
ENVOY_ADMIN_URL = f"http://127.0.0.1:{ENV.get('ENVOY_ADMIN_PORT', '9901')}"

COMPOSE_FILES = [ROOT / "compose.yaml"]


def use_overlay(path):
    """Adds a compose override file to every compose command."""
    COMPOSE_FILES.append(Path(path))


def compose_cmd(*args):
    files = [arg for f in COMPOSE_FILES for arg in ("-f", str(f))]
    return ["docker", "compose", "--project-directory", str(ROOT), *files, *args]


def compose(*args, check=True, quiet=True):
    out = subprocess.DEVNULL if quiet else None
    return subprocess.run(compose_cmd(*args), cwd=ROOT, check=check, stdout=out, stderr=out)


def compose_output(*args):
    return subprocess.run(compose_cmd(*args), cwd=ROOT, check=True, capture_output=True, text=True).stdout


def psql(service, user, db, sql):
    out = compose_output("exec", "-T", service, "psql", "-U", user, "-d", db, "-AtF", "\t", "-c", sql)
    return [line.split("\t") for line in out.splitlines() if line]


def orders_db(sql):
    return psql("ordersdb", ENV.get("ORDERS_DB_USER", "orders_service"), ENV.get("ORDERS_DB_DATABASE", "orders"), sql)


def inventory_db(sql):
    return psql("inventorydb", ENV.get("INVENTORY_DB_USER", "inventory_service"), ENV.get("INVENTORY_DB_DATABASE", "inventory"), sql)


def http(method, url, body=None, timeout=30, headers=None):
    """Returns (status, json body, response headers)."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"null"), resp.headers
    except urllib.error.HTTPError as e:
        return e.code, None, e.headers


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


def envoy_hosts():
    """Per-host stats from Envoy's admin API, keyed by upstream hostname."""
    with urllib.request.urlopen(f"{ENVOY_ADMIN_URL}/clusters", timeout=2) as resp:
        lines = resp.read().decode().splitlines()
    by_addr = {}
    for line in lines:
        parts = line.split("::")
        if len(parts) == 4 and parts[0] == "inventory" and ":" in parts[1]:
            by_addr.setdefault(parts[1], {})[parts[2]] = parts[3]
    return {stats.get("hostname", addr): stats for addr, stats in by_addr.items()}


def envoy_stats(prefix="cluster.inventory."):
    """Integer counters and gauges from Envoy's /stats, without the prefix."""
    url = f"{ENVOY_ADMIN_URL}/stats?filter=^{prefix.replace('.', chr(92) + '.')}"
    with urllib.request.urlopen(url, timeout=2) as resp:
        lines = resp.read().decode().splitlines()
    stats = {}
    for line in lines:
        name, _, value = line.partition(": ")
        if value.strip().lstrip("-").isdigit():
            stats[name[len(prefix):]] = int(value)
    return stats


def envoy_hosts_healthy():
    hosts = envoy_hosts()
    return len(hosts) == 2 and all(h.get("health_flags") == "healthy" for h in hosts.values())


def prepare_stack(reset):
    if reset:
        log("recreating stack (docker compose down -v && up --build)")
        compose("down", "-v", "--remove-orphans")
        compose("up", "-d", "--build", "--wait", "--remove-orphans", quiet=False)
    else:
        # Keeps data; also switches envoy's config if an overlay was added or dropped.
        compose("up", "-d", "--wait", "--remove-orphans")
    wait_for("orders service", lambda: http("GET", f"{ORDERS_URL}/healthz", timeout=2)[0] == 200)
    wait_for("both inventory replicas healthy in envoy", envoy_hosts_healthy)


def create_product(name, stock):
    code, body, _ = http("POST", f"{INVENTORY_URL}/products",
                         {"dedupId": str(uuid.uuid4()), "name": name, "description": "", "stock": stock})
    if code != 201:
        sys.exit(f"creating product failed: HTTP {code}")
    log(f"product {body['productId']} with stock {stock}")
    return body["productId"]


def json_logs(*services):
    """Parsed JSON log lines per service."""
    result = {}
    for svc in services:
        entries = []
        for line in compose_output("logs", "--no-log-prefix", "--no-color", svc).splitlines():
            line = line.strip()
            if line.startswith("{"):
                try:
                    entries.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
        result[svc] = entries
    return result


def fmt(counter):
    return " ".join(f"{k}={v}" for k, v in sorted(counter.items())) or "-"


def check_consistency(product, stock):
    """Returns a list of problems; empty means both databases agree."""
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

    log(f"consistency: {len(orders)} orders, {placed} placed, stock {final_stock}")
    return problems


def finish(problems):
    if problems:
        for prob in problems:
            log(f"FAIL: {prob}")
        log(f"FAIL ({len(problems)} problems)")
        sys.exit(1)
    log("PASS")
