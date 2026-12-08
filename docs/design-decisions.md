# Design decisions

Each entry gives the decision, the alternatives considered and what it costs.

## 1. Split pre-trade (synchronous) from post-trade (streaming)

**Decision.** The gateway answers orders synchronously from in-memory state. Everything that can be
late by tens of milliseconds (positions from fills, P&L, VaR, breaches, persistence) runs in the
streaming engine.

**Why.** An order check sits on the trading critical path. A post-trade risk view does not. Merging them
would either make order latency depend on databases, or make post-trade analytics as constrained as
the hot path.

**Cost.** Two copies of account state (gateway and engine), both derived from the same log by the same
code (`posttrade.ApplyLedgerEvent` and `ledger.Account`).

## 2. No network calls on the decision path

**Decision.** Balances, positions, limits, kill switches and marks are all local to the gateway. The
pipeline reads them under one shard lock.

**Alternatives.** Read positions from Redis or Postgres per order: simpler, and wrong under
concurrency unless you add distributed locks, and it adds a network round trip of latency.

**Cost.** Gateway state must be rebuilt on start (replay `account.events` and `risk.control`). The
replica reports ready only once it has caught up.

## 3. Fixed-point `int64` with 128-bit intermediates

**Decision.** Every quantity, price and amount is an `int64` scaled by 1e8 (`domain.Fixed`).
Multiplication and division use `math/bits` 128-bit intermediates and fail or saturate on overflow,
instead of wrapping.

**Alternatives.** `float64` is fast but inexact (0.1 + 0.2 ≠ 0.3, and margin checks drift). A
decimal library is exact but allocates and is roughly 10x slower.

**Cost.** Range is about ±92 billion at 8 decimal places, which is plenty for per-account notionals.
Saturation is treated as "too large", so a check always fails safe.

## 4. Single writer per account, everywhere

**Decision.** In the gateway an account belongs to one of 256 lock stripes on one replica (chosen
by rendezvous hashing). In the engine it belongs to one consumer-group member, because Kafka
partitions by account.

**Why.** Correctness of "is there enough margin for this order?" needs exclusive access to the account.
Partitioning gives that without distributed locks.

**Cost.** One hot account is bounded by one core. Rendezvous hashing means scaling the gateway
moves only the accounts owned by the added or removed replica, but it does need a peer-list change.

## 5. The log is the source of truth (event sourcing + CQRS)

**Decision.** `account.events` is authoritative. Postgres and Redis are read models that can be
dropped and rebuilt (`bulwark replay -reset`, then restart the engine). `bulwark replay` verifies the
read model against the log at any time.

**Why.** It makes recovery, auditing and new consumers cheap. A new risk model can replay history,
and an incident can be reproduced exactly.

**Cost.** Retention bounds replay. In production you would keep `account.events` longer (tiered
storage) or add periodic snapshot events so a replay starts from a snapshot rather than offset 0.
Locally, each benchmark run starts from an empty cluster.

## 6. Everything that moves money is on one partitioned topic

**Decision.** Fills, deposits and order-closed events share `account.events`, keyed by account.

**Why.** Kafka only orders within a partition. If deposits lived on another topic, the engine could
see a fill before the deposit that funded it and raise a false margin call.

## 7. Exactly-once effects, not exactly-once delivery

**Decision.** Consumers are at-least-once. The engine commits its read model **and** its log
checkpoint in one Postgres transaction, and on partition assignment it seeks to that checkpoint
(`AdjustFetchOffsetsFn`). Each account also records the last offset applied to it.

**Alternatives.** Kafka transactions (read-process-write) do not cover a Postgres sink. Committing
Kafka offsets separately from the database leaves a window where a crash double-applies or skips.

**Evidence.** The chaos runs kill an engine replica and a Kafka broker under load. `bulwark replay`
then rebuilds every account from the log and diffs it against Postgres. See
[benchmarks.md](benchmarks.md).

## 8. Transactional outbox for every side effect

**Decision.** Admin changes (limits, kill switches, deposits) and engine side effects (breaches, saga
events, mode changes, liquidation orders) are written to an `outbox` table in the same transaction as
the state that caused them. They are published only after that commit.

**Why.** "Write to the database, then publish to Kafka" loses the event if the process dies in
between. "Publish, then write" emits events for state that never committed.

**Detail.** The admin relay is woken by the API immediately after commit, which keeps the control
plane in tens of milliseconds, and polls as a fallback. Rows are claimed with
`FOR UPDATE SKIP LOCKED` so several admin replicas can relay safely. Consumers tolerate the rare
duplicate because IDs are deterministic.

## 9. Double-buffered engine commits that never skip a batch

**Decision.** A worker builds a batch, hands it to a committer goroutine and keeps applying records.
Only one commit is in flight, so checkpoints land in order. A failed commit is retried; it is never
abandoned.

**Why.** Under load the consumer loop used to stall for the whole commit: on the benchmark machine, about
750 ms per commit at 3,000 orders/s. With apply and commit overlapping, batches grow under load
instead of the loop stalling, and per-row commit cost amortizes over larger batches.

**Subtlety.** Later batches carry cumulative account state and newer checkpoints. Skipping a failed batch
would persist positions whose fills were never written. If the process dies instead, the next owner
resumes from the last good checkpoint, which is always consistent.

## 10. Auto-deleverage as a saga with compensation

**Decision.** A margin call starts a saga that moves the account to reduce-only and sends reduce-only
market orders sized to bring maintenance margin down to 50% of equity. It then waits for every order
to close and re-checks margin. It retries up to three times and **compensates** by killing the account
if it cannot restore margin or the orders do not close before the deadline.

**Why a saga.** The steps span services (engine → venue → engine) and can fail independently. There
is no distributed transaction to lean on, so each step is an event with a timeout and a defined
failure path.

**Idempotency.** The saga ID and order IDs derive from the triggering account offset. A replay after a
crash produces the same saga and the same orders, and the venue drops IDs it has already executed.

## 11. Poison records go to a dead-letter queue

**Decision.** A record the engine cannot apply (undecodable, unknown instrument, newer schema version) is
written to the `dlq` table and `account.events.dlq` with its error. The partition then moves on.
Operators list and redrive entries through the admin API.

**Why.** One bad record must not stall every account on its partition. A replay skips exactly the
records the engine dead-lettered, because both go through `ApplyLedgerEvent`.

## 12. Versioned event envelope and breaking-change checks

**Decision.** Every record is a protobuf `Envelope` with `type`, `version`, `event_id`,
`correlation_id`, `causation_id` and a W3C `traceparent`. Readers reject versions newer than they
understand, and those records go to the DLQ. CI runs `buf breaking` against `main`.

**Why.** The log outlives any single deployment. A schema change that breaks old readers is an outage
that will not show up until a replay.

## 13. Two-level rate limiting

**Decision.** Each account has a token bucket in gateway memory, which is exact because one replica
owns the account. An optional cluster-wide order cap uses a Redis Lua token bucket, but gateways
**lease** tokens in batches of 64 instead of calling Redis per order. Leases expire after 100 ms, so
an idle replica cannot hoard capacity. The script uses Redis server time, so replica clock skew does
not matter.

**Cost.** Overshoot is bounded by one lease per replica.

## 14. Reservations with a TTL

**Decision.** Accepted orders reserve exposure until the venue reports them closed. Reservations whose
close never arrives are released after two minutes, and a metric counts how many were.

**Why.** A lost venue message must not pin an account's buying power forever, and silently ignoring
open orders would let clients exceed limits with resting orders.

## 15. Snapshots for reads, cadence tuned to cost

**Decision.** The engine publishes account snapshots to a compacted topic and to Redis, where a
sorted set ranks accounts by maintenance-margin use for `GET /v1/risk/top`. Changed accounts are
published every second, and every account with positions every ten seconds.

**Why.** Publishing every account every second sent 10k Kafka messages and 20k Redis commands per
second while idle. Profiling the idle cluster found it.

## 16. Scale the engine on consumer lag, not CPU

**Decision.** KEDA scales the engine Deployment on Kafka lag for `bulwark-engine`, with fast scale-up
and a five-minute stabilization window for scale-down. Max replicas are bounded by partitions ÷
workers per pod.

**Why.** Lag measures what matters: how late accounts are being risk-checked. CPU can be low while
lag grows (a slow database) or high while lag is fine.

## 17. Measure open-loop, and say where numbers come from

**Decision.** The load generator schedules orders at a fixed rate and measures latency from each
order's *intended* send time. Results include drops, errors and the host's CPU and load. Every
number in the README is rendered from a results file by a script.

**Why.** Closed-loop testers slow down when the server stalls and so under-report tail latency
(coordinated omission). Numbers with no method behind them are not worth quoting.

## 18. Things found by profiling

- **Event encoding was 55% of the decision path.** It moved to publisher lanes after the reservation.
  This is safe because the reservation already guards later orders.
- **GC scanning was a quarter of gateway CPU under load.** Every account eagerly allocated a
  1,024-entry dedupe ring. Lazy allocation with a 128-entry default removed most of it.
- **Postgres commit time.** Writing every non-zero position of each dirty account amplified writes.
  The engine now tracks a per-account bitmask of changed instruments and writes those rows only.
  Fills moved from `INSERT … ON CONFLICT` to `COPY`.
- **Failover time.** Killing an engine with `SIGKILL` stalled its partitions for 45 s, which is franz-go's
  default session timeout. A 10 s session with 1 s heartbeats brought it to 10.7 s; the trade-off is that a
  pause longer than 10 s (GC, a starved node) causes a needless rebalance. Kafka-side group offsets also
  stopped advancing after a takeover with the mark-then-commit pattern, so a single coalescing committer
  now commits explicit offsets every 500 ms.
- **Kafka healthchecks.** The compose healthcheck started a JVM every few seconds per broker,
  which looked like broker CPU. It now probes quickly only during start-up.

## Known limitations

- **VaR:** parametric (variance-covariance) with an EWMA covariance sampled once a second. It ignores
  fat tails and liquidity. A historical or Monte Carlo model would slot in behind the same interface.
- **Venue:** a simulator; there is no real exchange connectivity.
- **Security:** gRPC runs without mTLS, and admin auth is static API keys. Production would use mTLS
  between services and OIDC for operators.
- **Gateway scaling:** adding a gateway replica requires a peer-list change and a rolling restart.
  A membership service, or Kafka-assigned ownership, would remove that step.
- **Replay start-up time:** grows with retained history until snapshot events are added (see decision 5).
