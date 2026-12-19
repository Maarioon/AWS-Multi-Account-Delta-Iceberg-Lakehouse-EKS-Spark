# AWS Multi-Account Delta/Iceberg Lakehouse with EKS & Spark: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Deploy the infrastructure](#deploy-the-infrastructure)
8. [Verify it works](#verify-it-works)
9. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
10. [Make it your own](#make-it-your-own)
11. [Troubleshooting](#troubleshooting)
12. [Clean up](#clean-up)
13. [Further reading](#further-reading)

## What you are building

Open-table lakehouse on EKS: Iceberg MERGE semantics, snapshot time travel and column-level PII masking for cross-account access.

**The problem it solves.** A multinational needs ACID tables, schema evolution and time travel on S3 across several AWS accounts, with sensitive columns masked per role.

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Intermediate |
| Time to reproduce | 3 to 5 hours including cloud deployment |
| What you need | Git, Python 3.11+, Terraform 1.5+, AWS CLI v2, kubectl |
| Cloud cost | Deploying the Terraform creates billable AWS resources; see [Clean up](#clean-up). Running the tests costs nothing. |

**How much has been verified.** The unit tests pass (3 tests on the last run). `terraform validate` passes for the Terraform in this repo, but it has **not** been applied to a real AWS account by the author, so read the plan carefully before you apply. Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |
| Terraform 1.6.0+ | `winget install --id Hashicorp.Terraform -e` | `brew install hashicorp/tap/terraform` | `terraform version` |
| AWS CLI v2 | `winget install --id Amazon.AWSCLI -e` | `brew install awscli` | `aws --version` |
| kubectl | `winget install --id Kubernetes.kubectl -e` | `brew install kubectl` | `kubectl version --client` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

**An AWS account** is also required for the deployment steps. Create one at <https://aws.amazon.com>, then create an IAM user or SSO profile for yourself (do not use the root user for daily work), and configure it:

```bash
aws configure sso        # recommended: short-lived credentials
# or: aws configure         # access key + secret for an IAM user
aws sts get-caller-identity   # prints the account you are about to change
```
Always run that last command before `terraform apply`. It prints the account ID and ARN that Terraform will act on. **Never paste that account ID into a public repository, issue or screenshot.**

## Get the code

```bash
git clone https://github.com/Maarioon/AWS-Multi-Account-Delta-Iceberg-Lakehouse-EKS-Spark.git
cd AWS-Multi-Account-Delta-Iceberg-Lakehouse-EKS-Spark
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `LICENSE` | MIT license |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `lakehouse/__init__.py` | Package marker |
| `lakehouse/masking.py` | Column-level masking by role. |
| `lakehouse/table.py` | Tiny model of an Iceberg table: atomic MERGE commits produce immutable snapshots. |
| `requirements-dev.txt` | Python dependencies |
| `spark/merge_job.py` | Python module |
| `terraform/.terraform.lock.hcl` | Pinned provider checksums (commit this file) |
| `terraform/main.tf` | Terraform configuration (4 resources) |
| `terraform/versions.tf` | Terraform and provider version pins |
| `tests/__init__.py` | Package marker |
| `tests/test_core.py` | Unit tests (3 test functions) |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
pytest>=8
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
3 passed, 1 warning in 0.04s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. Spark-on-Kubernetes (operator on EKS) runs jobs against Iceberg tables registered in...

**What and why.** Spark-on-Kubernetes (operator on EKS) runs jobs against Iceberg tables registered in the Glue catalog; the warehouse bucket lives in a central account and other accounts use cross-account roles.

**Implemented in Terraform.** This step is infrastructure, so it is built by these resources (see the full variable and resource tables in [Deploy the infrastructure](#deploy-the-infrastructure)):

| Resource | Name | Purpose |
|---|---|---|
| `aws_s3_bucket` | `warehouse` | S3 bucket |
| `aws_s3_bucket_versioning` | `warehouse` | Turns on object versioning for a bucket |
| `aws_s3_bucket_public_access_block` | `warehouse` | Blocks all public access to a bucket |
| `aws_glue_catalog_database` | `db` | Glue Data Catalog database |

To build this step yourself: copy the resource blocks into your own `.tf` file, change the names, run `terraform validate`, then `terraform plan` and read the plan before applying.

**Checkpoint 1.** Re-read the files above and confirm you can explain what each one does before moving on. If a test fails, the failure message names the exact function and the expected value.

### Step 2. MERGE INTO applies updates and inserts atomically; every commit creates a snapshot so...

**What and why.** `MERGE INTO` applies updates and inserts atomically; every commit creates a snapshot so `FOR TIMESTAMP AS OF` queries are possible.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 3. Lake Formation column filters mask PII for non-privileged roles; masking.py encodes...

**What and why.** Lake Formation column filters mask PII for non-privileged roles; `masking.py` encodes the same policy so it can be tested.

**Files for this step:** `lakehouse/masking.py`

`lakehouse/masking.py` explained: Column-level masking by role.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `mask_row` | def | `(row: dict, role: str) -> dict` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `mask_row` (line 8)
  - **Takes** `row` (`dict`), `role` (`str`)
  - **Decides on** `role in PRIVILEGED`
  - **Returns** `{k: '***' if k in PII else v for k, v in row.items()}`; `dict(row)`

<details>
<summary><code>lakehouse/masking.py</code> (11 lines) &mdash; click to read the full file</summary>

```python
"""Column-level masking by role."""
from __future__ import annotations

PII = {"email", "ssn", "phone"}
PRIVILEGED = {"compliance-admin"}


def mask_row(row: dict, role: str) -> dict:
    if role in PRIVILEGED:
        return dict(row)
    return {k: ("***" if k in PII else v) for k, v in row.items()}
```

</details>

**Checkpoint 3.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Step 4. Supporting files that wire the pieces together

**What and why.** Supporting files that wire the pieces together

**Files for this step:** `lakehouse/table.py`, `spark/merge_job.py`

`lakehouse/table.py` explained: Tiny model of an Iceberg table: atomic MERGE commits produce immutable snapshots.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `Table` | class | `` | Methods: `current`, `merge`, `as_of` |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `Table.__init__` (line 8)
  - **Takes** `key` (`str`)
  - **Updates state** `self.key`, `self.snapshots`
- `Table.current` (line 13)
  - **Returns** `self.snapshots[-1][1]`
- `Table.merge` (line 16)
  - **Takes** `updates` (`list[dict]`), `ts` (`int`)
  - **Decides on** `k in new`
  - **Calls** `deepcopy`, `update`
  - **Returns** `stats`
- `Table.as_of` (line 30)
  - **Takes** `ts` (`int`)
  - **Decides on** `not eligible`
  - **Calls** `ValueError`
  - **Returns** `eligible[-1][1]`
  - **Raises** `ValueError('no snapshot at or before that time')`

<details>
<summary><code>lakehouse/table.py</code> (34 lines) &mdash; click to read the full file</summary>

```python
"""Tiny model of an Iceberg table: atomic MERGE commits produce immutable snapshots."""
from __future__ import annotations

import copy


class Table:
    def __init__(self, key: str):
        self.key = key
        self.snapshots: list[tuple[int, dict]] = [(0, {})]

    @property
    def current(self) -> dict:
        return self.snapshots[-1][1]

    def merge(self, updates: list[dict], ts: int) -> dict:
        new = copy.deepcopy(self.current)
        stats = {"updated": 0, "inserted": 0}
        for u in updates:
            k = u[self.key]
            if k in new:
                new[k].update({c: v for c, v in u.items() if c != self.key})
                stats["updated"] += 1
            else:
                new[k] = dict(u)
                stats["inserted"] += 1
        self.snapshots.append((ts, new))             # single atomic commit
        return stats

    def as_of(self, ts: int) -> dict:
        eligible = [s for s in self.snapshots if s[0] <= ts]
        if not eligible:
            raise ValueError("no snapshot at or before that time")
        return eligible[-1][1]
```

</details>

<details>
<summary><code>spark/merge_job.py</code> (18 lines) &mdash; click to read the full file</summary>

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("IcebergLakehouse")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
         .config("spark.sql.catalog.glue_catalog.warehouse", "s3://lakehouse-warehouse/")
         .getOrCreate())

spark.sql("""
MERGE INTO glue_catalog.db.customer_orders t
USING new_orders s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.status = s.status, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT *
""")

# Time travel: SELECT * FROM glue_catalog.db.customer_orders FOR TIMESTAMP AS OF '2026-12-01 00:00:00'
```

</details>

**Checkpoint 4.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

## Deploy the infrastructure

> **Read this first.** The commands below create real AWS resources in your account, and some of them cost money while they exist. `terraform plan` is free and changes nothing, so always run it and read it before `apply`. When you finish experimenting run `terraform destroy` (see [Clean up](#clean-up)).

### Terraform root: `terraform`

Files: `main.tf`, `versions.tf`. Providers: aws.

**Resources it creates and why each exists**

| Resource | Name | Purpose |
|---|---|---|
| `aws_s3_bucket` | `warehouse` | S3 bucket |
| `aws_s3_bucket_versioning` | `warehouse` | Turns on object versioning for a bucket |
| `aws_s3_bucket_public_access_block` | `warehouse` | Blocks all public access to a bucket |
| `aws_glue_catalog_database` | `db` | Glue Data Catalog database |

**Step 1. Move into the folder and download the providers**

```bash
cd terraform
terraform init
```
`init` downloads the provider plugins and prepares the working directory. It is safe to run repeatedly.

**Step 2. Format and validate** (catches typos and wrong argument names without touching AWS)

```bash
terraform fmt -check
terraform validate
```
You should see `Success! The configuration is valid.`

**Step 3. (Optional) override variables.** Create `terraform.tfvars` next to the `.tf` files. It is git-ignored, so values stay private:

```hcl
# no variables to set
```
**Step 4. Preview the changes**

```bash
terraform plan -out tfplan
```
Read the list. `+` means create, `~` update in place, `-` destroy. On a first run you should see only `+` lines. If you see anything you do not understand, stop and ask before continuing.

**Step 5. Apply exactly the plan you reviewed**

```bash
terraform apply tfplan
```
**Step 6. Confirm the result**

```bash
terraform output
terraform state list
```
<details>
<summary><code>terraform/main.tf</code> (28 lines) &mdash; click to read the full file</summary>

```hcl
provider "aws" {
  region = "us-east-1"
}

data "aws_caller_identity" "me" {}

resource "aws_s3_bucket" "warehouse" {
  bucket = "lakehouse-warehouse-${data.aws_caller_identity.me.account_id}"
}

resource "aws_s3_bucket_versioning" "warehouse" {
  bucket = aws_s3_bucket.warehouse.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "warehouse" {
  bucket                  = aws_s3_bucket.warehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_glue_catalog_database" "db" {
  name = "db"
}
```

</details>

<details>
<summary><code>terraform/versions.tf</code> (9 lines) &mdash; click to read the full file</summary>

```hcl
terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }
}
```

</details>

## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_core.py` | `test_merge_updates_and_inserts` | Merge updates and inserts. |
| `tests/test_core.py` | `test_time_travel_sees_old_state_and_snapshots_are_immutable` | Time travel sees old state and snapshots are immutable. |
| `tests/test_core.py` | `test_masking_by_role` | Masking by role. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

**Further checks suggested by the project:**

- `pytest` covers merge outcomes, time travel and masking.
- `terraform validate`.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:


Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (28 lines) &mdash; click to read the full file</summary>

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12", cache: pip }
      - run: pip install -r requirements-dev.txt
      - run: python -m pytest -q

  terraform:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: hashicorp/setup-terraform@v3
        with: { terraform_version: 1.9.8 }
      - run: terraform -chdir=terraform fmt -check -recursive
      - run: terraform -chdir=terraform init -backend=false -input=false
      - run: terraform -chdir=terraform validate
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Set your own values.** Put your region, domain names and sizing in `terraform.tfvars`; nothing account-specific is committed. Never commit state files or credentials.
4. **Change one resource at a time.** Edit a `.tf` file, run `terraform plan`, read the diff, apply, and commit. Small steps are easy to roll back.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

### Design decisions you should understand before changing anything

| Challenge | Approach |
|---|---|
| Partial writes on crash | Commits are atomic snapshots; readers never see half a merge |
| Auditing/rollback | Time travel by snapshot or timestamp |
| PII exposure | Columns are masked unless the role is on the allow list |

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |
| `Error: No valid credential sources found` | AWS credentials missing or expired | `aws sso login` or `aws configure`, then `aws sts get-caller-identity` |
| `AccessDenied` during apply | The IAM identity lacks permission | Attach the permissions the failing service needs; the message names the action |
| `BucketAlreadyExists` / name taken | S3 and some other names are global | Add a unique suffix variable to the name |
| `Error acquiring the state lock` | A previous run was interrupted | Confirm nobody else is running, then `terraform force-unlock <ID>` |
| Plan wants to destroy something unexpectedly | Resource renamed or moved | Use `terraform state mv` or a `moved` block instead of recreating |
| Provider download fails (`PROTOCOL_ERROR`, timeout) | Flaky network | Re-run `terraform init`; set `TF_PLUGIN_CACHE_DIR` to cache providers |
| Spark job fails at startup | Missing connector JAR or Java | Install JDK 17 and pass the matching `--packages` for your Spark version |

## Clean up

Destroy cloud resources as soon as you finish so they stop costing money:

```bash
terraform destroy
```
Review the list, type `yes`, and wait. Afterwards check the AWS console (or `terraform state list`, which should be empty). Some resources such as KMS keys are scheduled for deletion after a waiting period; that is normal.

Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Terraform AWS provider docs](https://registry.terraform.io/providers/hashicorp/aws/latest/docs)
- [Spark Structured Streaming guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Apache Iceberg documentation](https://iceberg.apache.org/docs/latest/)
- [pytest documentation](https://docs.pytest.org/)
- [AWS documentation](https://docs.aws.amazon.com/)
- [Kubernetes documentation](https://kubernetes.io/docs/home/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

