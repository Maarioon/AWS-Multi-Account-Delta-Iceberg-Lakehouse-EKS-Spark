# AWS Multi-Account Delta/Iceberg Lakehouse with EKS & Spark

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

```bash
pip install -r requirements-dev.txt && python -m pytest
cd terraform && terraform init -backend=false && terraform validate
```

## How to prove it works

- `pytest` covers merge outcomes, time travel and masking.
- `terraform validate`.

## Layout

```
src dirs   lakehouse
terraform/  infrastructure
other       spark
tests/      unit tests
```

## License

MIT
