# Bulwark

**Real-time risk management for crypto trading: a synchronous pre-trade gateway and a streaming,
event-sourced post-trade engine.**

![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-streaming-244c5a?logo=grpc)
![Kafka](https://img.shields.io/badge/Kafka-KRaft%20x3-231F20?logo=apachekafka)
![Postgres](https://img.shields.io/badge/Postgres-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-KEDA-326CE5?logo=kubernetes&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-AWS-7B42BC?logo=terraform&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-Grafana-E6522C?logo=prometheus&logoColor=white)

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/divij-pawar/bulwark)

<!-- RESULTS:START -->
### Results at a glance

Measured on one 8-thread laptop (Ryzen 5 3450U, clocked around 1.4 GHz under load) running *everything*:
3 Kafka brokers, Postgres, Redis, the monitoring stack, every service and the load generator.
Every number links back to a raw result file through [docs/benchmarks.md](docs/benchmarks.md);
`make bench-report` regenerates them.

- Rebuilt **10,000 accounts and 396k fills** from the event log after killing an engine replica and a
  Kafka broker under load: **0 mismatches** against Postgres, **0 of 69,540 probes lost**.
- Sustained **3,000 orders/s** end to end (**1.37M events/min** across services) with **0 errors** and
  a **10 µs p50** pre-trade decision. The in-process pipeline does **366k decisions/s** on 8 threads.
- Engine failover after `SIGKILL`: **10.7 s** (bounded by the consumer session timeout, down from 45 s).
  Broker loss: **11.1 s**. The order path kept a 25 ms p99 with 0 errors during both.
- Kill switch enforced cluster-wide **107 ms** after the API call, limit changes in **51 ms**. A 5.5%
  crash on a 15x position was deleveraged and the account reactivated in **768 ms**.
- One engine replica drains **17.3k events/s** into Postgres (positions, fills and checkpoints in one
  transaction). In a **simulation** fed that capacity, lag-based autoscaling used **58–63% fewer
  replica-hours** than static peak provisioning.

| Metric | Design target | Measured | How |
|---|---|---|---|
| Pre-trade pipeline, under full load | p99 < 50 µs | p50 10 µs, p99 317 µs ✗ | gateway histogram, 3k orders/s |
| Pre-trade decisions, in-process | n/a | 366k/s (8 threads) | `BenchmarkCheckOrder` |
| Order round trip over gRPC streams | p99 < 2 ms | 1k/s: p50 2.5 ms, p99 18.5 ms ✗ · 3k/s: p50 8 ms, p99 163 ms ✗ | open-loop `loadgen` |
| Peak accepted rate (10x spike) | n/a | 8,776 orders/s, recovered in 4 s | `loadgen -scenario spike` |
| Engine throughput per replica | ≥ 100k fills/s | 17.3k events/s ✗ | durable backlog drain |
| Kill-switch propagation | < 100 ms | 107 ms ✗ · limits 51 ms ✓ | `bulwark e2e` |
| Lost or double-counted fills after failures | 0 | 0 ✓ | `bulwark replay` after `bulwark chaos` |
| Engine failover (SIGKILL) | < 15 s | 10.7 s ✓ | per-partition probes |
| Autoscaling savings (simulated) | n/a | 58–63% | `bulwark costsim` |

The latency and throughput targets were set for dedicated hardware. On this shared, thermally
throttled laptop (load average 20–40 during runs) they were missed, and the table says so instead of
quoting the targets. Rerun `make bench-report` on a real machine to see how far they move. Correctness
results (zero mismatches, zero lost probes) do not depend on hardware.

![Grafana dashboard under load](docs/screenshots/grafana-dashboard.png)
<!-- RESULTS:END -->

---

## What it does

**Pre-trade.** Every order goes through the gateway before it may trade. The gateway answers
over gRPC from in-memory state (no network calls on the decision path), checking:

| Check | Rejects when |
|---|---|
| Kill switches | global, per-symbol or per-account switch is on |
| Account mode | the account is reduce-only and the order would grow a position |
| Rate limit | the account exceeds its orders/second (token bucket), or a cluster-wide cap |
| Fat-finger | a limit price is more than N bps from the mark |
| Size | quantity or notional exceeds the per-order maximum |
| Spot short | a spot sell exceeds holdings net of resting sells |
| Position limit | the worst-case position (current + all resting orders) exceeds its notional limit |
| Exposure | gross or net notional across instruments would exceed its limit |
| Margin | initial margin on worst-case positions would exceed equity |

Accepted orders reserve their exposure until the venue reports them closed. A retry with the same
`client_order_id` returns the original decision instead of double-booking.

**Post-trade.** The engine consumes fills and deposits from the event log, keeps positions,
average prices and realized/unrealized P&L, and marks everything to market continuously. It computes
gross/net exposure, initial and maintenance margin and a parametric 1-day VaR (95/99, EWMA covariance).
Limit breaches open and clear as events. When an account falls below maintenance margin, an
**auto-deleverage saga** moves it to reduce-only, sends reduce-only liquidation orders, re-checks,
and kills the account as compensation if that fails.

**Operations.** An admin API covers limits, kill switches, account modes, deposits, risk queries
(top accounts by margin use), the audit log and dead-letter redrive. Every change goes through a
transactional outbox and is audited.

## Architecture

```mermaid
flowchart LR
    C[Clients] -- gRPC --> G[gateway<br/>pre-trade]
    G -- orders.accepted --> S[venue<br/>simulator]
    S -- "account.events<br/>(fills, closes)" --> E[engine<br/>post-trade]
    S -- "account.events" --> G
    S -- marketdata.ticks --> G & E
    A[admin API] -- "outbox → risk.control" --> G & E
    A -- deposits --> E
    E -- "state + checkpoint<br/>(one transaction)" --> PG[(Postgres)]
    E -- snapshots --> R[(Redis)]
    E -- "outbox → breaches, sagas,<br/>liquidation orders" --> K[(Kafka)]
```

`account.events` is the source of truth. Postgres and Redis are read models that can be dropped and
rebuilt from it, and `bulwark replay` proves they match. More in [docs/architecture.md](docs/architecture.md).

## Engineering highlights

- **Exactly-once effects over at-least-once delivery.** The engine commits its read model *and* its Kafka
  checkpoint in one Postgres transaction and seeks to that checkpoint when it takes over a partition.
  Kill an engine or a broker mid-load and the replay verifier still finds **zero** mismatches.
- **Transactional outbox for every side effect.** Admin changes and engine side effects (breaches,
  saga steps, liquidation orders) are published only after the state that caused them commits.
- **Single writer per account, no distributed locks.** Accounts are sharded by rendezvous hashing
  across gateway replicas (and 256 lock stripes within one) and by Kafka partition across engine workers.
- **Fixed-point arithmetic** (`int64` × 1e8, 128-bit intermediates, overflow saturates and so fails safe).
  No floats anywhere money is computed.
- **A deleverage saga with deterministic IDs**, so a replay after a crash regenerates the same orders
  rather than duplicates. It has a timeout and a compensating kill switch.
- **Dead-letter queue and versioned envelopes.** Poison records do not stall a partition, and `buf
  breaking` guards the wire format in CI.
- **Leased cluster-wide rate limiting.** A Redis Lua token bucket on server time, leased in batches,
  keeps Redis off the per-order path.
- **Profiling-driven.** Event encoding moved off the decision path (it was 55% of it), GC pressure was
  cut by lazy allocation, Postgres write amplification was removed, fills are bulk-loaded with `COPY`,
  and commits are double-buffered.

18 decisions with alternatives and trade-offs: [docs/design-decisions.md](docs/design-decisions.md).

## Quick start

**No dependencies.** Every service in one process on in-memory adapters:

```bash
make demo
```

**Full stack.** Three-broker KRaft Kafka, Postgres, Redis, every service, Prometheus, Grafana, Jaeger:

```bash
make up
```

```bash
make seed
```

```bash
make loadtest
```

Grafana is at <http://localhost:3000> (no login), Prometheus at <http://localhost:9090>, Jaeger at <http://localhost:16686>.

**Watch a margin call get handled.** The e2e suite builds a 15x-leveraged position, crashes BTC 5.5%
through the simulator and waits for the saga to deleverage and reactivate the account:

```bash
make e2e
```

Or by hand:

```bash
curl -s -XPOST localhost:7095/v1/shock -d '{"underlying":"BTC","pct":-15}'
```

```bash
curl -s -H 'X-API-Key: dev-viewer-key' 'localhost:7090/v1/risk/top?n=5' | jq
```

```bash
curl -s -H 'X-API-Key: dev-viewer-key' localhost:7090/v1/sagas | jq
```

## APIs

**gRPC** ([api/proto/bulwark/v1/gateway.proto](api/proto/bulwark/v1/gateway.proto)):
`CheckOrder`, `CheckOrderBatch` and `StreamOrders` (bidirectional, one decision per order, in order).

**Admin REST** (`X-API-Key`; viewer keys read, operator keys write):

| Method | Path | |
|---|---|---|
| GET | `/v1/accounts/{id}` | read model + live risk snapshot |
| GET | `/v1/accounts/{id}/fills` | fill history |
| POST | `/v1/accounts/{id}/deposits` | credit collateral (outbox, audited) |
| PUT | `/v1/accounts/{id}/mode` | `active` / `reduce_only` / `killed` |
| PUT | `/v1/limits/{account\|default}` | set limits |
| PUT | `/v1/kill-switch` | global or per-symbol |
| GET | `/v1/risk/top?n=` | accounts ranked by maintenance-margin use |
| GET | `/v1/breaches`, `/v1/sagas`, `/v1/audit` | history |
| GET / POST | `/v1/dlq`, `/v1/dlq/{id}/redrive` | dead letters |
| POST | `/v1/seed` | fund N accounts (demos and load tests) |

## Testing and verification

| Layer | What runs |
|---|---|
| Unit | fixed-point math, position/P&L math, every reject reason, reservations, rate limits, ownership balance and stability, VaR prior |
| Property | `Mul` against big-float math; equity against the raw cash-flow identity over random fill sequences |
| Concurrency | `go test -race`; consumer-group handoff never gives a partition two owners |
| Engine | exactly-once across a worker restart, saga resolve and escalate paths, dead-lettering |
| Integration | Postgres round trip (`COPY`, outbox IDs, duplicate-fill rejection) |
| End to end | `bulwark e2e`: 10 checks against a live deployment, in CI on both demo mode and the compose stack |
| Consistency | `bulwark replay`: rebuild every account from the log and diff it against Postgres |
| Chaos | `bulwark chaos`: per-partition probes measure processing gaps while replicas and brokers are killed |
| Load | `bulwark loadgen`: open-loop, coordinated-omission-safe, unary or streaming, steady / spike / soak |

## Deployment

- **Kubernetes** ([deploy/k8s](deploy/k8s)): kustomize base with `local` and `aws` overlays. The gateway
  is a StatefulSet (stable identities for account ownership), and the engine is a Deployment autoscaled
  by **KEDA on consumer lag**. Both have PodDisruptionBudgets and readiness gates that open only after
  state has been rebuilt from the log.
- **Terraform** ([deploy/terraform/aws](deploy/terraform/aws)): VPC, EKS, MSK, ElastiCache, RDS and ECR,
  with `demo` and `standard` sizing profiles.
- **Temporary AWS demo:** a `deploy-demo` workflow brings the stack up with an expiry time, and an hourly
  `teardown-demo` workflow destroys it once expired. About $0.45/hour; see [docs/cost.md](docs/cost.md).
- **CI:** vet, race tests, golangci-lint, buf lint and breaking-change checks, generated-code drift,
  e2e on demo mode and on the full compose stack with replay verification, Terraform validate,
  and kustomize render.

## Operations

A provisioned Grafana dashboard covers decisions and reject reasons, pipeline latency, control-plane
propagation, engine throughput, fill-to-persist latency, consumer lag per partition, portfolio exposure,
VaR and breaches. There are 12 alert rules, each linked to a [runbook](docs/runbook.md) section.
Traces flow from the gRPC call through Kafka (W3C `traceparent` in every envelope) to Jaeger.

## Repository layout

```
api/proto/bulwark/v1     protobuf: gateway service and event envelope
cmd/bulwark              one binary: gateway | engine | admin | simulator | demo | loadgen | e2e | replay | chaos | costsim | lag
internal/domain          fixed-point type, instruments, limits
internal/ledger          positions, P&L, valuation (shared by gateway and engine)
internal/pretrade        gateway: pipeline, checks, shards, ownership, rate limiting, gRPC server
internal/posttrade       engine: workers, risk evaluation, VaR, saga, apply function
internal/bus             event-log port: Kafka (franz-go) and in-memory implementations
internal/store           read-model port: Postgres (pgx, COPY) and in-memory; Redis snapshot cache
internal/admin           admin REST API and outbox relay
internal/sim             venue simulator: correlated price process and matcher
internal/{loadgen,e2e,replay,chaos,costsim}   verification tooling
deploy/                  Dockerfile, Kubernetes (kustomize + KEDA), Terraform (AWS)
monitoring/              Prometheus rules, Grafana dashboard (generated by scripts/gen-dashboard.py)
docs/                    architecture, design decisions, benchmarks, runbook, cost
```
