# Architecture

Bulwark splits risk into two paths with very different requirements:

- **Pre-trade** is synchronous. A client sends an order and waits for an accept or reject before the
  order may reach the venue. It must be fast and must never block on another system.
- **Post-trade** is asynchronous. Fills stream in from the venue. Positions, P&L, margin, VaR and limit
  breaches are maintained continuously, and the engine acts on them (auto-deleverage, kill switch).

The two halves share one source of truth: the **`account.events` log** in Kafka.

```mermaid
flowchart LR
    subgraph clients[Clients]
        C[Trading clients / loadgen]
    end

    subgraph pre[Pre-trade]
        G["gateway (StatefulSet)<br/>in-memory checks,<br/>account-sharded"]
    end

    subgraph venue[Venue]
        S["simulator<br/>GBM prices + matching"]
    end

    subgraph post[Post-trade]
        E["engine (Deployment, KEDA)<br/>positions, P&L, margin, VaR,<br/>breaches, deleverage saga"]
    end

    subgraph ops[Operations]
        A["admin API<br/>limits, kill switches,<br/>deposits, audit, DLQ"]
    end

    subgraph kafka[Kafka]
        O[(orders.accepted)]
        AE[(account.events)]
        T[(marketdata.ticks)]
        CT[(risk.control<br/>compacted)]
        SN[(risk.snapshots<br/>compacted)]
        BR[(risk.breaches / risk.sagas)]
    end

    PG[(Postgres<br/>read model + checkpoints<br/>+ outbox + audit)]
    RD[(Redis<br/>snapshots, risk ranking,<br/>cluster rate limit)]

    C -- "gRPC CheckOrder / StreamOrders" --> G
    G -- accepted orders --> O
    O --> S
    S -- fills, order closed --> AE
    S -- ticks --> T
    AE --> G
    AE --> E
    T --> G
    T --> E
    CT --> G
    CT --> E
    E -- "state + checkpoint (1 tx)" --> PG
    E -- snapshots --> SN
    E -- snapshots --> RD
    E -- "outbox: breaches, sagas,<br/>mode changes, liquidation orders" --> BR
    E -- liquidation orders --> O
    E -- mode changes --> CT
    A -- "change + audit + outbox (1 tx)" --> PG
    A -- relay --> CT
    A -- deposits --> AE
    A -- reads --> PG
    A -- reads --> RD
```

## Topics

| Topic | Key | Retention | Producers | Consumers | Purpose |
|---|---|---|---|---|---|
| `orders.accepted` | account | 24h | gateway, engine (liquidations) | simulator | Orders cleared to trade |
| `account.events` | account | 7d | simulator (fills, closes), admin (deposits) | gateway, engine | **Source of truth** for every balance and position change |
| `marketdata.ticks` | symbol | 6h | simulator | gateway, engine | Mark prices |
| `risk.control` | setting | compacted | admin, engine | gateway, engine | Limits, kill switches, account modes (latest value per key) |
| `risk.snapshots` | account | compacted | engine | dashboards, downstream consumers | Latest risk view per account |
| `risk.breaches` | account | 7d | engine | alerting, consumers | Limit breaches opened and cleared |
| `risk.sagas` | account | 7d | engine | consumers | Auto-deleverage state transitions |
| `risk.probes` | probe | 1h | engine | chaos harness | Per-partition liveness echo |
| `account.events.dlq` | topic/partition/offset | 30d | engine | operators (admin API) | Unprocessable records |

Everything that changes an account's balance (fills, deposits) is keyed by account on **one** topic, so
Kafka orders it per account. The engine never has to reconcile two streams to know an account's cash.

## Pre-trade path

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant P as Publisher lane
    participant K as Kafka

    C->>G: CheckOrder(order)
    Note over G: validate, ownership (rendezvous hash),<br/>global/symbol kill switch, mark price
    G->>G: lock account shard (1 of 256)
    Note over G: dedupe client_order_id<br/>account mode → rate limit → price band →<br/>max qty → max notional → spot short →<br/>position limit → gross/net exposure → margin
    G->>G: reserve exposure, record open order
    G->>G: unlock
    G-->>C: Decision{accepted}
    G->>P: enqueue (lane by shard)
    P->>K: OrderAccepted (async, idempotent producer)
```

- **State is local.** Balances and positions come from replaying `account.events`. Limits, modes and kill
  switches come from the compacted `risk.control` topic. Marks are a lock-free table updated from
  ticks. No check makes a network call.
- **Single writer per account.** Accounts are striped over 256 mutexes, and an account's checks and
  reservation happen under one lock, so two concurrent orders cannot both use the same margin.
- **Worst-case exposure.** Each check uses the position the account would have if every resting
  order on one side filled. Resting orders cannot be used to sneak past a limit.
- **Encoding is off the decision path.** The protobuf event is built by a publisher lane after the client
  has its answer. The reservation is already in memory, so later orders still see it.
- **Replicas own accounts** by rendezvous hashing over the configured peers. A misrouted order gets
  `NOT_OWNER` and the owner's address; the client library routes correctly up front.

## Post-trade path

Each engine replica runs N consumer-group members (workers). A worker exclusively owns the accounts on
its partitions, so account state needs no locks.

```mermaid
sequenceDiagram
    participant K as account.events
    participant W as Engine worker
    participant DB as Postgres
    participant X as Kafka (outbox targets)

    K->>W: partitions assigned
    W->>DB: load accounts, open breaches, active sagas,<br/>undelivered outbox, checkpoint
    W->>K: seek to checkpoint + 1
    loop every poll
        K->>W: batch of fills / deposits / closes
        Note over W: apply to ledger (skip if offset ≤ account offset)
        Note over W: every 250 ms: mark to market, VaR,<br/>breaches (edge-triggered), saga timeouts
        W-)DB: background commit: fills (COPY), accounts,<br/>changed positions, breaches, sagas, outbox, checkpoint
        DB--)W: committed
        W-)X: publish outbox rows (only after commit)
    end
```

- **Exactly-once effects.** Delivery is at-least-once, but the read model and the checkpoint commit in the
  same transaction. A new owner resumes after the checkpoint, and each account remembers the last
  offset it applied, so a record is never counted twice.
- **Side effects through the outbox.** Breaches, saga events, mode changes and liquidation orders are
  written to the outbox in the commit that caused them. They are published only once that commit is
  durable, and republished by the next owner if the process dies first.
- **Double-buffered commits.** A worker hands a finished batch to a committer goroutine and keeps
  applying records. The next commit waits for the previous one, so checkpoints stay ordered. A batch
  is never skipped: later batches carry cumulative state, so skipping one would persist state whose
  fills were never written.

## Auto-deleverage saga

```mermaid
stateDiagram-v2
    [*] --> Started: equity < maintenance margin
    Started --> OrdersSent: account → reduce-only,<br/>reduce-only market orders sized to<br/>bring maintenance ≤ 50% of equity
    OrdersSent --> Resolved: all orders closed and margin healthy
    OrdersSent --> OrdersSent: still unhealthy, attempt < 3
    OrdersSent --> Escalated: attempts exhausted, equity ≤ 0,<br/>or orders not closed by the deadline
    Resolved --> [*]: account → active
    Escalated --> [*]: account → killed (compensation),<br/>critical alert, human takes over
```

The saga ID and its order IDs derive from the triggering account offset. A replay after a crash
regenerates the *same* saga and the *same* orders, and the venue drops order IDs it has already
executed.

## Control plane

An operator change through the admin API commits three things in one Postgres transaction: the
control-state row, an audit entry and an outbox row. The relay publishes it to `risk.control`, waking
immediately on commit and polling as a fallback. Every gateway and engine consumes the compacted topic
from the beginning at start-up, so a new replica learns every current limit and kill switch before it
accepts traffic.

## Failure behaviour

| Failure | Effect | Recovery |
|---|---|---|
| Engine replica dies | Its partitions stop being processed | Group rebalances: immediately on graceful shutdown, after the 10 s session timeout on a crash (measured 10.7 s). The new owner loads the checkpoint and resumes. No fill is lost or double-counted |
| Kafka broker dies | Leaders move; producers and consumers retry | RF=3, `min.insync.replicas=2`: writes continue with one broker down. Measured stall 11.1 s, 0 probes lost |
| Postgres unavailable | Engine commits retry; consumption stalls behind the in-flight batch | Lag alert; engine resumes when the database returns |
| Gateway replica dies | Its accounts cannot trade | StatefulSet restarts it; it replays `account.events` and `risk.control` and only then reports ready |
| Venue loses an order | Exposure stays reserved | Gateway releases reservations after a TTL (2 min) and counts them in a metric |
| Malformed or unknown event | Would block the partition | Dead-lettered with the error; the partition moves on; operators can redrive after a fix |
