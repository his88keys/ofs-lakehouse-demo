# Snowflake variant — same reconciliation, on Snowflake

Rebuilds the field-ticket ↔ invoice ↔ payroll reconciliation on **Snowflake** (free trial),
mirroring the PySpark/Delta and dbt versions. Demonstrates Snowflake SQL, staging→gold layering,
and warehouse/stage/file-format setup.

```
snowflake/
├── 01_setup.sql     # database, warehouse, file format, stage, raw (bronze) tables + COPY INTO
├── 02_staging.sql   # silver views (conform types)
└── 03_gold.sql      # gold_exceptions + gold_recon_summary + the "screen of truth" queries
```

## Run it (Snowflake free trial)

1. Generate the CSVs: `python ../data/generate_sample_data.py` (writes `../data/raw/*.csv`).
2. Sign up for a **Snowflake free trial** (30 days, ~$400 credits — this XSMALL workload costs cents).
3. In a Snowsight worksheet, run **`01_setup.sql`**. For loading, either:
   - **Snowsight UI:** Data → Load Data, upload each CSV into its matching `raw.*` table, or
   - **PUT** the files to `@ofs_stage` (SnowSQL), then the `COPY INTO` statements run.
4. Run **`02_staging.sql`**, then **`03_gold.sql`**.

Final output (counts + dollars per leakage category, plus DSO):

```
+-----------+-----------------+------------+------------------+-----------------+
| UNBILLED_N| UNBILLED_DOLLARS| MISMATCH_N | AP_RISK_DOLLARS  | TOTAL_EXPOSURE  |
+-----------+-----------------+------------+------------------+-----------------+
```

## dbt-on-Snowflake (optional)
The `dbt/` models are warehouse-portable. Add a Snowflake output to `dbt/profiles.yml`
(`type: snowflake`, account/user/role/warehouse/database), point sources at the `raw` tables,
and `dbt build` rebuilds staging + gold on Snowflake — covering **dbt + Snowflake** together.

## What it backs on the résumé
Snowflake · SQL transformation pipelines · data modeling · warehouse setup —
the same logic running on all three of Delta/Databricks, dbt/DuckDB, and Snowflake.
