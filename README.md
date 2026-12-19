# AWS Multi-Account Delta/Iceberg Lakehouse with EKS & Spark

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

Open-table lakehouse on EKS: Iceberg MERGE semantics, snapshot time travel and column-level PII masking for cross-account access.

![Architecture](docs/architecture.svg)

## Problem

A multinational needs ACID tables, schema evolution and time travel on S3 across several AWS accounts, with sensitive columns masked per role.

## Architecture

- Spark-on-Kubernetes (operator on EKS) runs jobs against Iceberg tables registered in the Glue catalog; the warehouse bucket lives in a central account and other accounts use cross-account roles.
- `MERGE INTO` applies updates and inserts atomically; every commit creates a snapshot so `FOR TIMESTAMP AS OF` queries are possible.
- Lake Formation column filters mask PII for non-privileged roles; `masking.py` encodes the same policy so it can be tested.

| Component | Role |
|---|---|
| `lakehouse/table.py` | In-memory model of MERGE and snapshot time travel (mirrors Iceberg semantics) |
| `lakehouse/masking.py` | Role-based column masking |
| `spark/merge_job.py` | PySpark job with the Iceberg Glue catalog |
| `terraform/` | Warehouse bucket, Glue database |

## Operational challenges and how this design handles them

| Challenge | Approach |
|---|---|
| Partial writes on crash | Commits are atomic snapshots; readers never see half a merge |
| Auditing/rollback | Time travel by snapshot or timestamp |
| PII exposure | Columns are masked unless the role is on the allow list |

## Getting started

Full detail, with Windows and macOS/Linux commands, expected output and troubleshooting, is in the [step-by-step guide](docs/STEP-BY-STEP.md). The short version:

1. Install Git and Python 3.11+ (add Docker Desktop and Terraform if the guide's prerequisites list them).
2. Clone and enter the repo: `git clone https://github.com/Maarioon/AWS-Multi-Account-Delta-Iceberg-Lakehouse-EKS-Spark.git` then `cd` into it.
3. Create and activate a virtual environment: `python -m venv .venv` then `.\.venv\Scripts\Activate.ps1` (Windows) or `source .venv/bin/activate` (macOS/Linux).
4. Install and test:

```bash
pip install -r requirements-dev.txt && python -m pytest
cd terraform && terraform init -backend=false && terraform validate
```

5. Continue with *Build and understand it, step by step* in the guide to run the stack, deploy and adapt it.

## How to prove it works

- `pytest` covers merge outcomes, time travel and masking.
- `terraform validate`.

## Layout

Every tracked file and what it is for (the step-by-step guide explains each one in depth):

| Path | What it is |
|---|---|
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docs/architecture.md` | Documentation |
| `lakehouse/masking.py` | Column-level masking by role. |
| `lakehouse/table.py` | Tiny model of an Iceberg table: atomic MERGE commits produce immutable snapshots. |
| `requirements-dev.txt` | Python dependencies |
| `spark/merge_job.py` | Python module |
| `terraform/main.tf` | Terraform configuration (4 resources) |
| `terraform/versions.tf` | Terraform and provider version pins |
| `tests/test_core.py` | Unit tests (3 test functions) |

## License

MIT
