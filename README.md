# Kilatmart Envoy Load Balancer Demo

One orders service talks to two inventory replicas through Envoy, which load
balances (round robin + health checks), retries 5xx/connection failures on the
other replica, and enforces timeouts (2s per try, 10s total).

Slides (IF4052 B2 service proxy):
[Google Slides](https://docs.google.com/presentation/d/13k6_xyXbyjyxTgJV3SxJ9rTMIYHIcHk8Rz3WE36IaE8/edit?usp=sharing)

```
client -> orders :8080 -> envoy :8081 -> inventory1 / inventory2 -> inventorydb
             |
          ordersdb
```

## Running

```sh
cp .env.example .env
docker compose up -d --build
```

The databases start with sample data: 10 products and 5 placed orders (fixed
IDs in `config/init-*.sql`). Product `019a0000-0000-7000-8000-000000000010` is
out of stock, so ordering it returns 409.

Schemas are applied only when a database volume is first created. After a
schema change, recreate them with `docker compose down -v`.

```sh
# create a product (through envoy)
curl -H 'Content-Type: application/json' localhost:8081/products \
  -d '{"dedupId":"'$(uuidgen)'","name":"widget","description":"","stock":10}'

# place an order
curl -H 'Content-Type: application/json' localhost:8080/orders \
  -d '{"dedupId":"'$(uuidgen)'","productId":"019a0000-0000-7000-8000-000000000001","quantity":2}'
```

Envoy's admin UI is on `localhost:9901` (`/clusters` shows host health).

## Kill test

`test/kill_test.py` (Python 3 stdlib only) recreates the stack, places
concurrent orders while one inventory replica is frozen, SIGKILLs the orders
service mid-flight, restarts it and checks that both databases agree once the
reconciler is done. It wipes the stack's databases unless run with
`--no-reset`; see `--help` for knobs.

## Failover test

`test/failover_test.py` keeps a steady order load running while one inventory
replica is killed (`--mode kill`), stopped or frozen (`--mode pause`), then
brought back. Every second it prints order results and each replica's traffic
and health as Envoy sees it; at the end it prints per-phase stats and traces
of the slowest requests during the outage, showing every Envoy attempt and
which replica handled it.

Requests are traceable by `X-Request-Id`: orders forwards it to inventory,
and Envoy and every service log it as JSON, inventory replicas with their
instance name. To follow a request by hand:

```sh
docker compose logs envoy inventory1 inventory2 orders | grep <request-id>
```

## Degraded network test

`test/degraded_test.py` degrades one replica's link instead of taking it down:
latency (`--profile slow`), latency beyond Envoy's 2s per-try timeout
(`timeout`), heavy jitter (`jittery`) or hung connections (`blackhole`), or a
custom `--latency/--jitter`. It runs the stack with the `test/toxiproxy`
overlay, which routes Envoy's traffic to each replica through Toxiproxy, so it
needs no kernel netem support. Besides the failover test's output, it reports
the latency Envoy observed per replica.

Note that round robin keeps sending half the calls to a slow-but-healthy
replica: with `slow`, p50 goes from ~15ms to ~320ms. Outlier detection only
reacts to errors and timeouts.

## Total outage test

`test/outage_test.py` takes both replicas down at once (`--mode pause` freezes
them, `--mode kill` kills them). It checks that orders fails fast with a 5xx,
that retrying each failed order with its `dedupId` after recovery gives a
definitive answer (placed, or rejected if the reconciler had already aborted
it), that new orders succeed again, and that both databases agree.

## Envoy stats checks

The failover, degraded and outage tests snapshot Envoy's `/stats` at every
phase change, print the per-phase increase of the relevant counters (retries,
per-try timeouts, ejections, panic routing, ...) and assert what Envoy should
have done in that scenario, e.g. no retries while healthy, retries and an
ejection when a replica dies, no retries dropped by the retry budget.

## How orders stay consistent

Placing an order is a two-phase commit, with the orders service as
coordinator and inventory reservations as the prepared state:

1. Record the order as `prepare` (with its `dedupId`).
2. Reserve stock → on success record `commit`, on rejection record `aborting`.
3. Commit (or abort) the reservation → record `placed` (or `aborted`).

Every decision is persisted before it is sent, and every inventory call is
idempotent, so Envoy retries and repeated attempts are safe. A failed request
returns 5xx; retrying with the same `dedupId` resumes the same order. A
background reconciler finishes `commit`/`aborting` orders and aborts `prepare`
orders stuck for more than 30s. On startup, every `prepare` order is aborted
right away, since the process that owned it is gone (this assumes a single
orders instance). Aborted reservations are kept as tombstones so
a delayed reserve can't take stock afterwards.
