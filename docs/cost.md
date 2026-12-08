# Running the AWS demo without a standing bill

The live AWS environment is meant to exist for a few hours at a time, not permanently.

## How it is switched on and off

- **On:** Actions → `deploy-demo` → *Run workflow*, with `hours` (default 3). It runs
  `terraform apply -var size=demo -var expires_at=<now + hours>`, builds and pushes the image to ECR,
  installs KEDA and applies the `aws` kustomize overlay.
- **Off, automatically:** `teardown-demo` runs hourly. It reads `expires_at` from the Terraform state and
  runs `terraform destroy` once that time has passed. Every resource is also tagged `bulwark-demo=true`
  with `expires_at`, so anything left behind is easy to find.
- **Off, now:** run `teardown-demo` by hand (`force` defaults to true).

One-time setup: an S3 bucket for Terraform state (`TF_STATE_BUCKET`) and an IAM role trusted for GitHub
OIDC (`AWS_ROLE_ARN`), stored as repository secrets. No long-lived AWS keys live in GitHub.

## What the `demo` profile costs

Approximate us-east-1 on-demand list prices. Check the
[AWS pricing calculator](https://calculator.aws/) before relying on them; prices change.

| Resource | Demo sizing | ≈ $/hour |
|---|---|---|
| EKS control plane | 1 cluster | 0.10 |
| EKS nodes | 2 × t3.large | 0.17 |
| MSK | 2 × kafka.t3.small, 20 GB each | 0.10 |
| NAT gateway | 1 (single AZ) | 0.05 |
| ElastiCache | 1 × cache.t4g.micro | 0.02 |
| RDS Postgres | db.t4g.micro, 20 GB, single AZ | 0.02 |
| **Total** | | **≈ 0.45** |

A three-hour demo costs roughly **$1.50** plus a little data transfer. Left running for a month, the same
stack would cost about $330, which is why the teardown workflow exists.

## Cheaper ways to show it

Most of the time you do not need AWS at all:

| Option | Cost | What you get |
|---|---|---|
| `bulwark demo` | free | Every service in one process on in-memory adapters; no Docker |
| `make up` | free | The full stack (3-broker Kafka, Postgres, Redis, Grafana) on your machine |
| GitHub Codespaces | free tier | `make up` in the browser; reviewers click one badge |
| Recorded walkthrough | free | The breach → deleverage → kill-switch flow on Grafana |
