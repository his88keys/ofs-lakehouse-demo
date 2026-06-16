# dbt path — gold reconciliation as dbt models (DuckDB)

Rebuilds the same field-ticket ↔ invoice ↔ payroll reconciliation as **dbt models**, standalone
on **DuckDB** — no Spark or Databricks account needed. Demonstrates dbt project structure,
staging→marts layering, refs, and tests.

```
dbt/
├── dbt_project.yml
├── profiles.yml                 # DuckDB, local file
└── models/
    ├── staging/                 # silver-equivalent: stg_field_tickets / stg_invoices / stg_payroll (+ tests)
    └── marts/                   # gold_exceptions + gold_recon_summary (+ tests)
```

## Run it

```bash
pip install dbt-duckdb
python ../data/generate_sample_data.py     # if you haven't already (writes ../data/raw/*.csv)
cd dbt
dbt build --profiles-dir .                 # runs models + tests
```

Then inspect results:

```bash
duckdb ofs.duckdb "select * from gold_recon_summary"
duckdb ofs.duckdb "select category, count(*), round(sum(abs(dollars))) dollars from gold_exceptions group by 1 order by 3 desc"
```

`dbt docs generate && dbt docs serve --profiles-dir .` renders the lineage graph
(raw CSV → staging → marts) — nice to screenshot for the portfolio.

## What it backs on the résumé
dbt · data modeling (staging/marts layering) · tests · SQL transformation pipelines —
the same business logic as the PySpark/Delta version, in the modern-ELT idiom.
