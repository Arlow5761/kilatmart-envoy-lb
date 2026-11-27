# Kilatmart Envoy Load Balancer Demo

One orders service talks to two inventory replicas through Envoy, which load
balances (round robin + health checks), retries 5xx/connection failures on the
other replica, and enforces timeouts (2s per try, 10s total).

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

Schemas are applied only when a database volume is first created. After a
schema change, recreate them with `docker compose down -v`.

```sh
# create a product (through envoy)
curl -H 'Content-Type: application/json' localhost:8081/products \
  -d '{"dedupId":"'$(uuidgen)'","name":"widget","description":"","stock":10}'

# place an order
curl -H 'Content-Type: application/json' localhost:8080/orders \
  -d '{"dedupId":"'$(uuidgen)'","productId":"<id>","quantity":2}'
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
