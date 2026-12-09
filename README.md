# Bulwark

**Real-time risk management for crypto trading: a microsecond pre-trade gateway and a streaming,
event-sourced post-trade engine.**

![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-streaming-244c5a?logo=grpc)
![Kafka](https://img.shields.io/badge/Kafka-KRaft%20x3-231F20?logo=apachekafka)
![Postgres](https://img.shields.io/badge/Postgres-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-KEDA-326CE5?logo=kubernetes&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-AWS-7B42BC?logo=terraform&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-Grafana-E6522C?logo=prometheus&logoColor=white)

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/divij-pawar/Bulwark?quickstart=1)

## Overview

Bulwark is the risk layer of a crypto trading platform, built as a distributed system in Go:

- **Pre-trade gateway (gRPC).** Checks every order against limits, margin and kill switches entirely
  from in-memory state, with no network calls on the decision path: a **10 µs** median decision.
- **Post-trade engine (Kafka streams).** Maintains positions, P&L, margin and value-at-risk per
  account, and runs an **auto-deleverage saga** when an account falls below maintenance margin.
- **Event-sourced and exactly-once.** Every balance change is an event on Kafka. Postgres and Redis
  are rebuildable read models, committed atomically with the consumer checkpoint. After killing
  engine replicas and Kafka brokers under load, a full replay found **zero mismatches**.
- **Production tooling.** Kubernetes with KEDA lag-based autoscaling, Terraform for AWS, CI with
  end-to-end and chaos verification, Prometheus alerts with runbooks, Grafana and Jaeger tracing.

**Contents:** [Results](#results) · [Try it](#try-it) · [Architecture](#architecture) ·
[What it checks](#what-it-checks) · [Engineering highlights](#engineering-highlights) ·
[Performance](#performance) · [Testing](#testing-and-verification) · [Deployment](#deployment) ·
[Operations](#operations) · [APIs](#apis) · [Repository layout](#repository-layout) ·
[Further reading](#further-reading)

## Results

Measured with the entire system (3 Kafka brokers, Postgres, Redis, monitoring, every service and the
load generator) running on a single 4-core laptop. Method and raw data under [Performance](#performance).

- **Correct under failure.** Killed an engine replica and a Kafka broker under load, then rebuilt
  10,000 accounts and 396k fills from the event log: **0 mismatches** against Postgres and
  **0 of 69,540** health probes lost.
- **Fast decisions.** **3,000 orders/s** sustained end to end (**1.37M events/min** across all
  services) with **0 errors**. A pre-trade decision takes **10 µs** (median), and the decision
  pipeline alone handles **366k orders/s** on 8 threads.
- **Quick recovery.** A crashed engine's work moves to another replica in **10.7 s** (down from 45 s
  after tuning), and a lost Kafka broker costs **11.1 s**. Order checks are unaffected throughout:
  0 errors and a p99 below 26 ms.
- **Fast controls.** A kill switch takes effect across the cluster in **107 ms**, and a limit change in
  **51 ms**. A 5.5% price crash against a 15x-leveraged account is detected, the position reduced and
  the account reactivated in **768 ms**.
- **Cost-aware scaling.** One engine replica writes **17.3k events/s** to Postgres. A simulation using
  that capacity shows lag-based autoscaling needing **58–63% fewer replica-hours** than provisioning
  for peak (simulated, not real cloud spend).

![Grafana dashboard under load](docs/screenshots/grafana-dashboard.png)

## Try it

**Requirements:** Go 1.26+ and `make`. The full stack also needs Docker with Compose and about 8 GB of
free memory. `jq` is optional, for reading JSON output.

### Option 1: one process, no Docker (about a minute)

```bash
make demo
```

This builds the binary and runs every service in one process with in-memory stand-ins for Kafka,
Postgres and Redis. It funds 500 accounts, sends background orders, and prints the addresses and
some commands to try. In a second terminal, run the end-to-end suite against it:

```bash
make e2e
```

It runs 10 checks, including a real margin call: it opens a 15x-leveraged BTC position, crashes the
price 5.5% through the simulator, and waits for the engine to deleverage and reactivate the account.
Then inspect the result:

```bash
curl -s -H 'X-API-Key: dev-viewer-key' localhost:7090/v1/sagas | jq
```

```bash
curl -s -H 'X-API-Key: dev-viewer-key' 'localhost:7090/v1/risk/top?n=5' | jq
```

The first shows each deleverage attempt and how it ended; the second ranks accounts by margin use,
with live equity, exposure and VaR.

### Option 2: the full stack with dashboards (about 5 minutes)

Three Kafka brokers, Postgres, Redis, every service, Prometheus, Grafana and Jaeger, in Docker:

```bash
make up
```

```bash
make seed
```

```bash
make loadtest
```

`make seed` funds 10,000 accounts. `make loadtest` sends 2,000 orders/s for 60 seconds (set `RPS=` to
change it). While it runs, open Grafana at <http://localhost:3000> (no login). Prometheus is at
<http://localhost:9090> and traces are in Jaeger at <http://localhost:16686>. To run the end-to-end
suite, including a real margin call, use `make e2e`. Stop everything and delete its data with
`make down`.

### Option 3: in the browser

Click **Open in GitHub Codespaces** above and choose a 4-core machine. Once the container has built (a
few minutes the first time), run the Option 2 commands in its terminal and open port 3000 from the
**Ports** tab.

### Risk calculator

With any of the options running, open <http://localhost:7090/ui> (in Codespaces, port 7090). Type a
portfolio of collateral and positions, or pick a preset, to see its equity, leverage, margin and 1-day
VaR. The shock sliders move each underlying, and the page shows how far prices can fall before a
margin call. The page sends the portfolio to `POST /v1/whatif`, which values it with the same ledger
and VaR code the engine uses. Nothing is traded or stored.

![Risk calculator with an over-leveraged portfolio in a margin call](docs/screenshots/whatif-ui.png)

Run `make help` to see every command.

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

1. A client sends an order to the **gateway**, which accepts or rejects it from memory.
2. Accepted orders go to the **venue** (here, a simulator that generates prices and fills).
3. Fills come back on `account.events`, the single source of truth for every balance change. The
   gateway uses them to stay current; the **engine** uses them to compute risk and act on it.
4. Operators change limits and kill switches through the **admin API**, and every gateway and engine
   applies the change within about 100 ms.

Postgres and Redis are read models that can be dropped and rebuilt from the event log, and
`bulwark replay` proves they match it. Sequence diagrams, topics and failure behaviour are in
[docs/architecture.md](docs/architecture.md).

## What it checks

**Pre-trade.** The gateway runs these checks on every order, in this order, using only in-memory state:

| Check | Rejects when |
|---|---|
| Kill switches | the global or per-symbol switch is on, or the account has been killed |
| Account mode | the account is reduce-only and the order would grow a position |
| Rate limit | the account exceeds its orders/second (token bucket), or a cluster-wide cap |
| Fat-finger | a limit price is more than N basis points from the market price |
| Size | quantity or notional exceeds the per-order maximum |
| Spot short | a spot sell exceeds holdings net of resting sells |
| Position limit | the worst-case position (current plus all resting orders) exceeds its limit |
| Exposure | gross or net notional across instruments would exceed its limit |
| Margin | initial margin on worst-case positions would exceed equity |

Accepted orders reserve their exposure until the venue reports them closed. A retry with the same
`client_order_id` returns the original decision instead of double-booking.

**Post-trade.** The engine consumes fills and deposits from the event log, keeps positions, average
prices and realized/unrealized P&L, and marks everything to market continuously. It computes gross and
net exposure, initial and maintenance margin, and a parametric 1-day value-at-risk (95% and 99%, EWMA
covariance). Limit breaches open and clear as events. When an account falls below maintenance margin,
an **auto-deleverage saga** moves it to reduce-only, sends liquidation orders, re-checks, and kills the
account if that fails.

**Operations.** An admin API covers limits, kill switches, account modes, deposits, risk queries, the
audit log and dead-letter redrive. Every change is audited and published through a transactional outbox.

## Engineering highlights

- **Exactly-once effects over at-least-once delivery.** The engine commits its read model *and* its
  Kafka position in one Postgres transaction, and resumes from that position after a failover. Kill an
  engine or a broker mid-load and the replay check still finds zero mismatches.
- **Transactional outbox for every side effect.** Admin changes and engine actions (breaches, saga
  steps, liquidation orders) are published only after the state that caused them is committed.
- **One writer per account, no distributed locks.** Accounts are spread across gateway replicas by
  rendezvous hashing (and across 256 lock stripes within one), and across engine workers by Kafka
  partition.
- **Fixed-point arithmetic.** Money is an `int64` scaled by 10⁸ with 128-bit intermediates; overflow
  saturates, so a check fails safe instead of wrapping. No floating point wherever money is computed.
- **Crash-safe deleveraging.** Saga and order IDs are derived from the triggering event, so a replay
  after a crash regenerates the same orders rather than duplicates. Each step has a timeout and a
  compensating action.
- **Poison records cannot stall the system.** They go to a dead-letter queue with their error, and
  `buf breaking` in CI guards the event schema against incompatible changes.
- **Cluster-wide rate limiting off the hot path.** A Redis token bucket hands out tokens in leased
  batches, so Redis is not called per order.
- **Driven by profiling.** Moving event encoding off the decision path (it was 55% of it), lazy
  allocation to cut GC pressure, writing only changed positions, bulk-loading fills with `COPY`, and
  double-buffered commits.

Eighteen design decisions, each with the alternatives considered and their costs, are in
[docs/design-decisions.md](docs/design-decisions.md).

## Performance

All numbers come from one laptop, a Ryzen 5 3450U (4 cores / 8 threads, 13 GB RAM), running the whole
system at once: 3 Kafka brokers, Postgres, Redis, the monitoring stack, every service and the load
generator. Latency is measured open-loop from each order's intended send time, so stalls are not
hidden (no coordinated omission). Each figure links to its raw result file through
[docs/benchmarks.md](docs/benchmarks.md), and `make bench-report` reproduces the whole set on any machine.

| Metric | Result | How it was measured |
|---|---|---|
| Lost or double-counted fills after failures | **0** across 10,000 accounts, 396k fills | `bulwark replay` after `bulwark chaos` |
| Pre-trade decision, under 3k orders/s | p50 **10 µs**, p99 317 µs | gateway pipeline histogram |
| Pre-trade decisions, in-process | **366k/s** on 8 threads | `BenchmarkCheckOrder` |
| Order round trip over gRPC streams | 1k/s: p50 2.5 ms, p99 18.5 ms · 3k/s: p50 8 ms, p99 163 ms | open-loop `loadgen` |
| Peak accepted rate (10x spike) | **8,776 orders/s**; p99 back within 2x of baseline 4 s after the spike | `loadgen -scenario spike` |
| Engine throughput per replica | **17.3k events/s**, durably committed to Postgres | backlog drain |
| Control plane | kill switch **107 ms**, limit change **51 ms** | `bulwark e2e` |
| Margin call to deleveraged and reactivated | **768 ms** | `bulwark e2e` |
| Failover after SIGKILL | engine **10.7 s**, Kafka broker **11.1 s** | per-partition probes |
| Autoscaling vs. static peak provisioning | **58–63%** fewer replica-hours (simulated) | `bulwark costsim` |

Latency tails at 3k orders/s reflect a laptop shared by 14 containers. The decision itself stays in
microseconds, and correctness results (zero mismatches, zero lost probes) do not depend on hardware.

## Testing and verification

| Layer | What runs |
|---|---|
| Unit | fixed-point math, position and P&L math, every reject reason, reservations, rate limits, account ownership, VaR |
| Property | multiplication against big-float math; equity against a cash-flow identity over random fill sequences |
| Concurrency | `go test -race`; a consumer-group handoff never gives a partition two owners |
| Engine | exactly-once across a worker restart, saga success and escalation paths, dead-lettering |
| Integration | Postgres round trip (`COPY`, outbox IDs, duplicate-fill rejection) |
| End to end | `bulwark e2e`: 10 checks against a live deployment, run in CI against both demo mode and the full stack |
| Consistency | `bulwark replay`: rebuild every account from the event log and compare it with Postgres |
| Chaos | `bulwark chaos`: per-partition probes measure processing gaps while replicas and brokers are killed |
| Load | `bulwark loadgen`: open-loop (immune to coordinated omission), unary or streaming, steady, spike or soak |

## Deployment

- **Kubernetes** ([deploy/k8s](deploy/k8s)): kustomize base with `local` and `aws` overlays. The gateway
  is a StatefulSet, giving stable identities for account ownership. The engine is a Deployment
  autoscaled by **KEDA on consumer lag**. Both have PodDisruptionBudgets, and readiness checks that
  pass only once state has been rebuilt from the log.
- **Terraform** ([deploy/terraform/aws](deploy/terraform/aws)): VPC, EKS, MSK, ElastiCache, RDS and ECR,
  with `demo` and `standard` sizing profiles.
- **Temporary AWS demo:** a `deploy-demo` workflow brings the stack up with an expiry time, and an hourly
  `teardown-demo` workflow destroys it once it expires. About $0.45/hour; see [docs/cost.md](docs/cost.md).
- **CI:** vet, race tests, golangci-lint, buf lint and breaking-change checks, a generated-code drift
  check, the end-to-end suite on demo mode and on the full stack with replay verification, Terraform
  validation and a kustomize render.

## Operations

A provisioned Grafana dashboard covers decisions and reject reasons, pipeline latency, control-plane
propagation, engine throughput, fill-to-persist latency, consumer lag per partition, portfolio exposure,
VaR and breaches. Each of the 12 Prometheus alert rules links to a section of the
[runbook](docs/runbook.md). Traces follow an order from the gRPC call through Kafka (a W3C
`traceparent` in every event) to Jaeger.

## APIs

**gRPC** ([api/proto/bulwark/v1/gateway.proto](api/proto/bulwark/v1/gateway.proto)):
`CheckOrder`, `CheckOrderBatch` and `StreamOrders` (bidirectional, one decision per order, in order).

**Admin REST** (`X-API-Key` header; viewer keys can read, operator keys can also write):

| Method | Path | Purpose |
|---|---|---|
| GET | `/v1/accounts/{id}` | read model and live risk snapshot |
| GET | `/v1/accounts/{id}/fills` | fill history |
| POST | `/v1/accounts/{id}/deposits` | credit collateral (audited) |
| PUT | `/v1/accounts/{id}/mode` | `active`, `reduce_only` or `killed` |
| GET / PUT | `/v1/limits`, `/v1/limits/{account\|default}` | read or set limits |
| PUT | `/v1/kill-switch` | global or per-symbol |
| GET | `/v1/risk/top?n=` | accounts ranked by maintenance-margin use |
| GET | `/v1/breaches`, `/v1/sagas`, `/v1/audit` | history |
| GET / POST | `/v1/dlq`, `/v1/dlq/{id}/redrive` | dead letters |
| GET | `/v1/instruments` | tradable instruments |
| POST | `/v1/whatif` | risk of a hypothetical portfolio, with price shocks (no side effects) |
| POST | `/v1/seed` | fund N accounts (demos and load tests) |

## Repository layout

```
api/proto/bulwark/v1     protobuf: gateway service and event envelope
cmd/bulwark              one binary: gateway | engine | admin | simulator | demo | loadgen | e2e | replay | chaos | costsim | lag
internal/domain          fixed-point type, instruments, limits
internal/ledger          positions, P&L, valuation (shared by gateway and engine)
internal/pretrade        gateway: pipeline, checks, shards, ownership, rate limiting, gRPC server
internal/posttrade       engine: workers, risk evaluation, VaR, saga, event application
internal/bus             event log: Kafka (franz-go) and in-memory implementations
internal/store           read model: Postgres (pgx, COPY) and in-memory; Redis snapshot cache
internal/admin           admin REST API, outbox relay and the risk calculator page (/ui)
internal/whatif          what-if portfolio valuation on the engine's risk code
internal/sim             venue simulator: correlated price process and matcher
internal/{loadgen,e2e,replay,chaos,costsim}   verification tooling
deploy/                  Dockerfile, Kubernetes (kustomize + KEDA), Terraform (AWS)
monitoring/              Prometheus rules, Grafana dashboard (generated by scripts/gen-dashboard.py)
docs/                    architecture, design decisions, benchmarks, runbook, cost
```

## Further reading

| Document | What's in it |
|---|---|
| [Architecture](docs/architecture.md) | components, Kafka topics, sequence diagrams, failure behaviour |
| [Design decisions](docs/design-decisions.md) | 18 decisions with alternatives and trade-offs, profiling findings, known limitations |
| [Benchmarks](docs/benchmarks.md) | every measurement, the method behind it, and the raw result files |
| [Runbook](docs/runbook.md) | what to do for each alert |
| [Cost](docs/cost.md) | running the AWS demo for a few dollars, and free alternatives |

## License

[MIT](LICENSE)
