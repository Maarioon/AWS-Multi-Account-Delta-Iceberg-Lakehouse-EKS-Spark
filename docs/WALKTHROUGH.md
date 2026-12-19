# Hands-on walkthrough: an Iceberg lakehouse with atomic MERGE, time travel and column masking

A lakehouse stores data as files in object storage but behaves like a database: **ACID commits**, upserts with `MERGE`, **time travel** and fine-grained access control. This project teaches the three ideas with a tiny executable model (`lakehouse/table.py`, `lakehouse/masking.py`) and shows the real thing as a Spark SQL job against an **Apache Iceberg** table in the AWS Glue catalog.

Time: about 75 minutes. Python 3.11+ for the model. Terraform 1.6+ and a lab AWS account for the storage. Running the Spark job needs a Spark environment with the Iceberg and AWS bundles (EMR, EKS or local Spark): described below, not provided as code here.

> Scope note: despite the long title, this repository contains the learning model, the masking rule, the Spark `MERGE` job, and an S3 warehouse bucket with a Glue database. It does **not** provision an EKS cluster, a Spark operator or multi-account sharing; those are extensions.

---

## Step 1. Tests

```powershell
git clone https://github.com/Maarioon/AWS-Multi-Account-Delta-Iceberg-Lakehouse-EKS-Spark.git
cd AWS-Multi-Account-Delta-Iceberg-Lakehouse-EKS-Spark
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q
```

## Step 2. Snapshots, MERGE and time travel (`lakehouse/table.py`)

In Iceberg, a table is a pointer to a **snapshot**: an immutable list of data files. A write creates a *new* snapshot and moves the pointer in one atomic step, so readers see either the old or the new table, never a half-written one. The model mirrors that: `Table(key)` holds a list of `(timestamp, rows)` snapshots; `merge(updates, ts)` copies the current rows, updates matching keys, inserts new ones, appends one new snapshot and returns the counts. `as_of(ts)` returns the latest snapshot at or before `ts`. Real run:

```python
t = Table("order_id")
t.merge([{"order_id": 1, "status": "new"}, {"order_id": 2, "status": "new"}], ts=100)
# {'updated': 0, 'inserted': 2}
t.merge([{"order_id": 1, "status": "paid"}, {"order_id": 3, "status": "new"}], ts=200)
# {'updated': 1, 'inserted': 1}
t.as_of(150)              # {1: {... 'new'}, 2: {... 'new'}}        the table as it was between the commits
t.as_of(250)[1]           # {'order_id': 1, 'status': 'paid'}
len(t.snapshots)          # 3  (empty initial snapshot + two commits)
t.as_of(-5)               # ValueError: no snapshot at or before that time
```

Time travel answers "what did this report show last Tuesday?" and makes **rollback** trivial (point the table at an older snapshot). The cost: old files stay until you expire snapshots (`CALL system.expire_snapshots(...)`), so schedule that.

## Step 3. Column masking by role (`lakehouse/masking.py`)

`mask_row(row, role)` replaces personally identifying columns (`email`, `ssn`, `phone`) with `***` unless the role is in the privileged set (`compliance-admin`). Real run:

```text
analyst          -> {'id': 1, 'email': '***', 'ssn': '***', 'phone': '***', 'city': 'X'}
compliance-admin -> {'id': 1, 'email': 'a@b.c', 'ssn': '123', 'phone': '555', 'city': 'X'}
```

This is the idea; **do not rely on application-side masking for real data protection**. In AWS, enforce it in the platform with **Lake Formation column-level permissions** (grant `SELECT` on specific columns) or Athena/Redshift masking policies, so a user who bypasses your code still cannot read the columns.

## Step 4. The real thing: Spark and Iceberg (`spark/merge_job.py`)

The job builds a Spark session with the Iceberg SQL extensions and a **Glue catalog** named `glue_catalog` whose warehouse is S3, then runs:

```sql
MERGE INTO glue_catalog.db.customer_orders t
USING new_orders s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.status = s.status, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT *
```

It is exactly the model's `merge` at scale, and the final comment shows time travel: `SELECT * FROM glue_catalog.db.customer_orders FOR TIMESTAMP AS OF '2026-12-01 00:00:00'`.

Before it can run you need to: create the table (`CREATE TABLE glue_catalog.db.customer_orders (order_id bigint, status string, updated_at timestamp) USING iceberg`), register a source view named `new_orders`, and have the Iceberg Spark runtime and AWS bundle jars on the classpath (on EMR, enable Iceberg in the cluster configuration).

**A mismatch to fix:** the job's warehouse is `s3://lakehouse-warehouse/`, but Terraform creates the bucket `lakehouse-warehouse-<account id>`. Change the Spark config to the real bucket name or the job will write to a bucket you do not own.

## Step 5. The infrastructure (`terraform/main.tf`)

`aws_s3_bucket.warehouse` named `lakehouse-warehouse-<account id>` with **versioning** on and public access blocked, plus a Glue Data Catalog database `db`. That is the storage and catalog Iceberg needs.

```powershell
aws sso login
cd terraform
terraform init
terraform validate
terraform plan -out tfplan
terraform apply tfplan
```

## Exercises

1. Add `rollback(ts)` to `Table` that makes an old snapshot current by appending a copy of it.
2. Add deletes to `merge` (`{"op": "delete"}` rows) and a `WHEN MATCHED AND s.op='d' THEN DELETE` clause in Spark.
3. Make `merge` fail atomically if any update lacks the key (and test that no snapshot was added).
4. Add a Lake Formation column grant in Terraform for the `analyst` role.
5. Write the Terraform for an EKS cluster and run the Spark job with the Spark operator (an advanced project).

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Cannot find catalog plugin class` | Iceberg jars missing | Add the Iceberg Spark runtime bundle |
| Access denied on S3 | Spark's role lacks bucket permissions | Grant read/write on the warehouse bucket |
| Table not found | `db.customer_orders` not created | Create it with `USING iceberg` first |
| Storage keeps growing | Snapshots never expired | Run snapshot expiration and orphan file removal |

## Clean up

Empty the bucket (all versions), then `terraform destroy`.
