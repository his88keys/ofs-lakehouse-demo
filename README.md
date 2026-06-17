# Oilfield-Services Lakehouse — Field Ticket ↔ Invoice ↔ Payroll Reconciliation

A medallion-architecture **Databricks / Delta Lake** pipeline that ingests messy oilfield-services
operational data and surfaces the money leaking between the systems a shop already runs:
**field tickets, invoices, and payroll.**

It answers the questions an OFS owner can't answer today:
- *Did we bill everything we did?* (unbilled signed tickets)
- *Do the books agree with the field?* (ticket vs invoice amount mismatches)
- *Which tickets will bounce from the operator's AP?* (missing AFE / signature)
- *Are we paying for hours we didn't bill?* (payroll vs ticket LEM hours)
- *How slow are we getting paid?* (DSO aging)

> Built to run **locally first** (PySpark + Delta, no account) and **unchanged on Databricks Free Edition**.

---

## Architecture (medallion / lakehouse)

```
   raw CSV (messy field exports)
            │
            ▼
   ┌─────────────────┐    Bronze  — land raw, schema-on-read, immutable history
   │   BRONZE (Delta) │
   └─────────────────┘
            │  clean types · dedupe · conform keys
            ▼
   ┌─────────────────┐    Silver  — conformed, query-ready tickets / invoices / payroll
   │   SILVER (Delta) │
   └─────────────────┘
            │  join + reconcile + flag exceptions
            ▼
   ┌─────────────────┐    Gold    — recon_summary ($ leakage) + exceptions (row-level)
   │    GOLD (Delta)  │
   └─────────────────┘
            │
            ▼
   analytics / dashboard / "one screen of truth"
```

## What it demonstrates (résumé-backing, all real)

- **Databricks / Delta Lake** medallion architecture (bronze/silver/gold)
- **PySpark** transformations at scale (DataFrame API, joins, aggregations, window functions)
- **Data modeling** — conforming disparate operational sources to shared keys
- **Data-quality / reconciliation** engineering — the actual business value
- Clean, documented, reproducible pipeline with synthetic-but-realistic data
- **dbt** — the same gold reconciliation rebuilt as dbt models on DuckDB (`dbt/`), with tests + lineage
- **Snowflake** — same logic again in Snowflake SQL (`snowflake/`); one business problem on three engines

## Tech stack

PySpark · Delta Lake · Python · (optional) dbt-duckdb · Databricks Free Edition

---

## Run it locally (no account needed)

Requires Python 3.10+ and a JDK (Java 11 or 17) on PATH — Spark needs Java.

```bash
pip install -r requirements.txt
python data/generate_sample_data.py      # writes messy CSVs to data/raw/
python src/pipeline.py                    # builds bronze → silver → gold (Delta) + prints the recon summary
```

You'll see output like:

```
=== OFS RECONCILIATION SUMMARY ===
Unbilled signed tickets:        7   ($48,200 revenue at risk)
Ticket/invoice amount mismatch: 4   ($6,350 net billing error)
Tickets missing AFE or signature: 9 (will bounce from operator AP)
Payroll hours billed vs paid gap: 31.5 hrs (labor not recovered)
Avg DSO (job → invoice):        18.4 days
```

Gold Delta tables land in `data/lake/gold/`. Inspect with any Delta reader or re-load in Spark.

## Run it on Databricks (Free Edition)

1. Create a free account at databricks.com → **Free Edition**.
2. Create a personal access token (User Settings → Developer → Access tokens).
3. See [RUN_ON_DATABRICKS.md](RUN_ON_DATABRICKS.md) — upload `notebooks/databricks_run.py` as a notebook, or use Databricks Connect to run `src/pipeline.py` against a cluster. Same code, no changes.

## dbt path (covers the dbt skill)

`dbt/` rebuilds the gold reconciliation as **dbt models** on DuckDB — staging→marts layering,
refs, and tests, no Spark needed:

```bash
pip install dbt-duckdb
cd dbt && dbt build --profiles-dir .
```

See [dbt/README.md](dbt/README.md). Same business logic as the PySpark/Delta version, in the
modern-ELT idiom — backs the dbt line on the résumé.

---

## Project layout

```
databricks_ofs_lakehouse/
├── README.md
├── requirements.txt
├── data/
│   └── generate_sample_data.py   # synthetic field tickets / invoices / payroll (with realistic anomalies)
├── src/
│   └── pipeline.py               # bronze → silver → gold medallion pipeline (PySpark + Delta)
├── notebooks/
│   └── databricks_run.py         # Databricks notebook version (same logic)
├── dbt/                          # dbt-duckdb project — gold reconciliation as dbt models
├── snowflake/                    # Snowflake SQL variant — same logic on Snowflake
└── RUN_ON_DATABRICKS.md
```
