# Runbook

Every Prometheus alert links to a section here. Admin API calls below need an operator key
(`X-API-Key`); read-only calls work with a viewer key.

## Gateway latency

**Alert:** `GatewayDecisionLatencyHigh`: in-process pipeline p99 above 500 µs for 2 minutes.

1. Check the *Pipeline latency* and *Decisions / s* panels. A rise in traffic or a single hot account
   (all its orders serialize on one shard lock) are the usual causes.
2. Profile the gateway: `go tool pprof http://<gateway>:7071/debug/pprof/profile?seconds=15`.
   Look for GC (`runtime.scanObject`) and lock contention (`sync.(*Mutex).Lock`).
3. If load is balanced but high, add a gateway replica: raise `replicas` and append the new address to
   `BULWARK_GATEWAY_PEERS` on every replica, then roll out. Only accounts owned by the new replica
   move, and clients route by the same hash.

## Publish failures

**Alert:** `GatewayPublishFailures`: accepted orders failed to reach `orders.accepted`.

Orders were accepted (exposure reserved) but never reached the venue. Their reservations expire after
`gateway.reservation_ttl`.

1. Check Kafka broker health and `bulwark_produce_errors_total` by topic.
2. If brokers are down, consider the global kill switch so clients stop receiving accepts that cannot
   be executed:
   `curl -XPUT -H 'X-API-Key: …' admin/v1/kill-switch -d '{"scope":"global","enabled":true,"reason":"kafka down"}'`
3. After recovery, release the switch (`"enabled": false`).

## Reject spike

**Alert:** `RejectRateSpike`: more than 20% of orders rejected for 5 minutes.

1. Look at *Rejections by reason*.
   - `price_band`: the mark feed may be stale or a market is gapping. Check `marketdata.ticks` and the
     simulator or venue.
   - `insufficient_margin` / `position_limit`: usually genuine client behaviour; check
     `GET /v1/risk/top`.
   - `rate_limited`: a client is over its rate limit; raise it with `PUT /v1/limits/{account}` if that
     is intended.
   - `not_owner`: a client is not routing by account. It should use the client library or honour
     `owner_hint`.
2. Inspect one account as a gateway replica sees it: `GET <gateway>:7071/debug/accounts/{id}`.

## Engine lag

**Alert:** `EngineConsumerLagHigh`: more than 50,000 unprocessed account events.

Positions, breaches and margin calls are running late; pre-trade checks are not affected.

1. The *Consumer lag by partition* panel shows whether lag is on every partition (capacity) or one
   (a hot account, or a stuck worker).
2. Capacity: KEDA scales up to `maxReplicaCount`. Beyond partitions ÷ workers-per-pod, more pods sit idle;
   increase `kafka.partitions` for future topics instead.
3. Slow database: the *Commit duration* panel rising alongside lag means Postgres is the bottleneck.
   Commits retry rather than skip, so nothing is lost while Postgres recovers.
4. A single stuck partition with logs showing `commit failed; retrying` means investigate Postgres.
   Restarting the worker is safe: the next owner resumes from the last committed checkpoint.

## DLQ

**Alert:** `DeadLetteredRecords`: the engine could not process some records.

1. `GET /v1/dlq` lists entries with their error.
2. Typical causes: a fill for an instrument missing from config (`invalid fill … symbol`), or an
   envelope version newer than the deployed engine (`unsupported envelope version`).
3. Fix the cause (add the instrument, finish the deployment), then redrive:
   `POST /v1/dlq/{id}/redrive`. Redrives are audited.
4. Verify afterwards with `bulwark replay`.

## Saga escalated

**Alert:** `DeleverageEscalated`: auto-deleverage failed and the account was killed.

1. `GET /v1/sagas?account={id}` shows every attempt and why it stopped: deadline passed, equity
   exhausted, or attempts used up.
2. `GET /v1/accounts/{id}` shows the remaining positions and live risk.
3. Decide on manual action. When it is safe to resume trading, set the mode back to reduce-only first:
   `PUT /v1/accounts/{id}/mode {"mode":"reduce_only","reason":"…"}`, then to `active`.

## Margin calls open

**Alert:** `MarginCallsOpen`: an account is below maintenance margin.

Usually transient: the saga should resolve it within seconds. If it persists:

1. Check that the venue is filling liquidation orders (`bulwark_sim_events_total`, or the real venue).
2. Check for a saga per account in `GET /v1/sagas`. An open breach with no saga means the account
   is already killed.

## Global kill switch

**Alert:** `GlobalKillSwitchEngaged`: the global kill switch is rejecting every order.

This is expected while an operator has deliberately halted trading. If nobody meant to:

1. `GET /v1/audit` shows who turned it on, when, and the reason they gave.
2. Confirm the cause is resolved, then release it:
   `curl -XPUT -H 'X-API-Key: …' admin/v1/kill-switch -d '{"scope":"global","enabled":false,"reason":"…"}'`
3. The *Decisions / s* panel should show accepts again within a second.

## Slow fill persistence

**Alert:** `EngineFillToPersistSlow`: fills take more than 2 s (p99) to reach the Postgres read model.

The engine's in-memory risk view is still current if consumer lag is low; what is late is the queryable
read model (`/v1/accounts`, fills, breach history).

1. Check the *Commit duration / batch size* panel. Growing commit time means Postgres is slow
   (CPU, disk, locks); check its own metrics and slow-query log.
2. If consumer lag is also rising, follow [Engine lag](#engine-lag).
3. Commits are retried, never skipped, so slow persistence delays the read model but loses nothing.

## Slow control propagation

**Alert:** `ControlPropagationSlow`: limit and kill-switch changes take over 1 s (p99) to reach gateways.

1. Check [Slow outbox relay](#slow-outbox-relay) first: if the admin relay is slow, everything after it is too.
2. Otherwise check Kafka health and the gateways' consumption of `risk.control` (*Consumer lag by
   partition*, and produce/consume errors).
3. A gateway that is CPU-starved applies control records late; see [Gateway latency](#gateway-latency).

## Slow outbox relay

**Alert:** `OutboxRelaySlow`: admin changes take over 2 s (p99) from commit to Kafka.

1. Check the admin service logs for relay errors (Kafka produce failures, Postgres errors).
2. A growing number of unpublished `outbox` rows means the relay is stuck. Restarting the admin
   service is safe: rows are claimed with `FOR UPDATE SKIP LOCKED` and republished; consumers
   tolerate duplicates.

## Service down

**Alert:** `ServiceDown`: Prometheus cannot scrape a service.

1. Check the pod or container (`kubectl -n bulwark get pods`, or `docker compose ps`) and its logs.
2. Every service exposes `/healthz` (process up) and `/readyz` (ready for traffic). A gateway or engine
   that is up but not ready is still rebuilding state from the log; wait for it.
3. A gateway that stays down leaves its accounts unable to trade; an engine that stays down shows up
   as [Engine lag](#engine-lag).

## Rebuild the read model

The read model is derived from `account.events` and can be rebuilt at any time:

```bash
kubectl -n bulwark scale deployment/engine --replicas=0
bulwark replay -reset            # deletes accounts, positions, fills, breaches, sagas, checkpoints
kubectl -n bulwark scale deployment/engine --replicas=2
bulwark lag -until-zero          # watch the rebuild
bulwark replay                   # verify: expects 0 mismatches
```

## Verify state at any time

`bulwark replay` takes a consistent snapshot of the read model and its checkpoints, replays the log up
to exactly those offsets, and reports any account whose balance, position, average price or realized
P&L differs. It is safe to run against a live system.
