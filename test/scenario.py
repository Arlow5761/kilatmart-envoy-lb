"""Load generation, live monitoring and reporting shared by the scenario tests."""

import threading
import time
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor

from stack import ORDERS_URL, envoy_hosts, envoy_stats, http, json_logs, log

REPLICAS = ("inventory1", "inventory2")


class Load:
    """Places orders at a fixed rate, tagging each with its phase."""

    def __init__(self, product, run_id, rate, workers, phase):
        self.product, self.run_id, self.rate = product, run_id, rate
        self.phase = phase
        self.results = []
        self.lock = threading.Lock()
        self.stopped = threading.Event()
        self.pool = ThreadPoolExecutor(max_workers=workers)
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()

    def stop(self):
        self.stopped.set()
        self.thread.join()
        self.pool.shutdown(wait=True)

    def _run(self):
        n = 0
        interval = 1 / self.rate
        next_at = time.monotonic()
        while not self.stopped.is_set():
            n += 1
            self.pool.submit(self._place, f"{self.run_id}-{self.phase}-{n}", self.phase)
            next_at += interval
            time.sleep(max(0, next_at - time.monotonic()))

    def _place(self, rid, phase):
        dedup = str(uuid.uuid4())
        start = time.monotonic()
        code = place_order(self.product, dedup, rid)
        with self.lock:
            self.results.append({"rid": rid, "phase": phase, "status": code, "dedup": dedup,
                                 "submitted": start, "ms": (time.monotonic() - start) * 1000})


def place_order(product, dedup, rid, timeout=30):
    """Returns the HTTP status, or "conn-error"."""
    try:
        code, _, _ = http("POST", f"{ORDERS_URL}/orders", {"dedupId": dedup, "productId": product, "quantity": 1},
                          timeout=timeout, headers={"X-Request-Id": rid})
        return code
    except Exception:
        return "conn-error"


class Monitor:
    """Prints order results and Envoy's per-replica stats every second."""

    STATS = ("rq_success", "rq_error", "rq_timeout", "cx_connect_fail")

    def __init__(self, load):
        self.load = load
        self.stopped = threading.Event()
        self.health_seen = defaultdict(set)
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
            ok = [r for r in fresh if r["status"] == 201]
            p50 = percentile([r["ms"] for r in ok], .5)
            parts = [f"{self.load.phase:<9} orders ok+{len(ok):<3} fail+{len(fresh) - len(ok):<3} p50 {p50:>5.0f}ms"]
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


def percentile(values, pct):
    if not values:
        return 0
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * pct))]


class Report:
    """Joins client results with Envoy and inventory logs by request id."""

    def __init__(self, load):
        self.load = load
        log("collecting logs")
        run_id = load.run_id
        # Envoy buffers its access log; wait until it has a line for every call.
        expected = 2 * sum(r["status"] == 201 for r in load.results)
        deadline = time.monotonic() + 20
        while True:
            logs = json_logs("envoy", *REPLICAS)
            seen = sum(str(e.get("request_id", "")).startswith(run_id) for e in logs["envoy"])
            if seen >= expected or time.monotonic() > deadline:
                break
            time.sleep(1)

        self.envoy = defaultdict(list)
        for e in logs["envoy"]:
            if str(e.get("request_id", "")).startswith(run_id):
                self.envoy[e["request_id"]].append(e)
        self.served = defaultdict(list)
        for svc in REPLICAS:
            for e in logs[svc]:
                if e.get("msg") == "request" and str(e.get("request_id", "")).startswith(run_id):
                    self.served[e["request_id"]].append(e)

        self.by_phase = defaultdict(list)
        for r in load.results:
            self.by_phase[r["phase"]].append(r)

    def failed(self):
        return [r for r in self.load.results if r["status"] != 201]

    def calls(self, phase):
        """Calls that reached each replica during a phase."""
        return Counter(e["instance"] for r in self.by_phase[phase] for e in self.served[r["rid"]])

    def print_phases(self, phases):
        print()
        print(f"{'phase':<9} {'orders':>6} {'ok':>5} {'fail':>5} {'p50 ms':>7} {'p99 ms':>7} {'max ms':>7} "
              f"{'inventory1':>10} {'inventory2':>10} {'retried':>8}")
        for phase in phases:
            rs = self.by_phase[phase]
            ok = [r for r in rs if r["status"] == 201]
            lat = [r["ms"] for r in rs]
            calls = self.calls(phase)
            retried = sum(1 for r in rs for e in self.envoy[r["rid"]] if int(e.get("attempts") or 1) > 1)
            print(f"{phase:<9} {len(rs):>6} {len(ok):>5} {len(rs) - len(ok):>5} {percentile(lat, .5):>7.0f} "
                  f"{percentile(lat, .99):>7.0f} {max(lat, default=0):>7.0f} "
                  f"{calls['inventory1']:>10} {calls['inventory2']:>10} {retried:>8}")
        print("(inventory columns: calls that reached each replica, 2 per order; retried: calls Envoy had to retry)")

    def print_replica_latency(self, phases):
        """Envoy-observed latency of calls whose final attempt went to each replica."""
        print()
        print(f"{'phase':<9} " + " ".join(f"{name + ' calls':>16} {'p50':>6} {'p99':>6}" for name in REPLICAS))
        for phase in phases:
            per = defaultdict(list)
            for r in self.by_phase[phase]:
                for e in self.envoy[r["rid"]]:
                    per[e.get("upstream")].append(int(e.get("duration_ms") or 0))
            print(f"{phase:<9} " + " ".join(
                f"{len(per[n]):>16} {percentile(per[n], .5):>6} {percentile(per[n], .99):>6}" for n in REPLICAS))
        print("(Envoy call latency in ms, by the replica that answered)")

    def print_traces(self, phase, n):
        for r in sorted(self.by_phase[phase], key=lambda r: -r["ms"])[:n]:
            print()
            print(f"trace {r['rid']}  client got {r['status']} in {r['ms']:.0f}ms")
            for e in sorted(self.envoy[r["rid"]], key=lambda e: e.get("time", "")):
                action = e["path"].rsplit("/", 1)[-1]
                failure = e.get("failure") or ""
                attempts = int(e.get("attempts") or 1)
                print(f"  envoy  {e['method']:<6} {action:<8} -> {e.get('upstream') or '-':<10} status={e['status']} "
                      f"attempts={attempts} flags={e.get('flags')} {e.get('duration_ms')}ms"
                      + (f" failure={failure}" if failure and failure != "-" else ""))
                hits = {str(s.get("attempt")): s for s in self.served[r["rid"]]
                        if s["path"] == e["path"] and s["method"] == e["method"]}
                for i in range(1, attempts + 1):
                    s = hits.get(str(i))
                    if s:
                        note = "" if i == attempts else " (Envoy had already given up on this attempt)"
                        print(f"         attempt {i}: handled by {s['instance']}, "
                              f"status={s['status']} {s['duration_ms']}ms{note}")
                    else:
                        print(f"         attempt {i}: reached no replica (connect failure or timeout)")


class PhaseStats:
    """Snapshots Envoy's /stats at each phase change to report per-phase deltas."""

    COUNTERS = (
        "upstream_rq_total",
        "upstream_rq_retry",
        "upstream_rq_retry_success",
        "upstream_rq_retry_limit_exceeded",
        "upstream_rq_retry_overflow",
        "upstream_rq_per_try_timeout",
        "upstream_rq_timeout",
        "upstream_cx_connect_fail",
        "upstream_cx_none_healthy",
        "health_check.failure",
        "outlier_detection.ejections_enforced_total",
        "outlier_detection.ejections_overflow",
        "lb_healthy_panic",
    )
    GAUGES = ("membership_healthy", "outlier_detection.ejections_active")

    def __init__(self):
        self.order = []
        self.snapshots = {}

    def begin(self, phase):
        self.snapshots[phase] = envoy_stats()
        self.order.append(phase)

    def end(self):
        self.snapshots["_end"] = envoy_stats()

    def _after(self, phase):
        i = self.order.index(phase)
        return self.snapshots[self.order[i + 1] if i + 1 < len(self.order) else "_end"]

    def delta(self, phase, name):
        return self._after(phase).get(name, 0) - self.snapshots[phase].get(name, 0)

    def gauge_at_end(self, phase, name):
        return self._after(phase).get(name, 0)

    def total(self, name):
        return sum(self.delta(p, name) for p in self.order)

    def print(self):
        print()
        print(f"{'envoy /stats (cluster.inventory)':<46}" + "".join(f"{p:>10}" for p in self.order))
        for name in self.COUNTERS:
            print(f"{name:<46}" + "".join(f"{self.delta(p, name):>10}" for p in self.order))
        for name in self.GAUGES:
            print(f"{name + ' (at end)':<46}" + "".join(f"{self.gauge_at_end(p, name):>10}" for p in self.order))
        print("(counters are increases during each phase)")

    def check(self, expectations):
        """expectations: (phase or None for all, stat, op, value) tuples."""
        ops = {"==": lambda a, b: a == b, ">": lambda a, b: a > b, ">=": lambda a, b: a >= b, "<=": lambda a, b: a <= b}
        problems = []
        for phase, name, op, value in expectations:
            actual = self.total(name) if phase is None else self.delta(phase, name)
            if not ops[op](actual, value):
                where = "overall" if phase is None else f"during {phase}"
                problems.append(f"envoy {name} {where} was {actual}, expected {op} {value}")
        return problems
