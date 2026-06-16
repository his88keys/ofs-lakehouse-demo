# Running on Databricks (Free Edition)

The local run proves the pipeline works. This puts the **same logic on Databricks** so you can
say (truthfully) you built and ran a Delta medallion pipeline on the platform.

## 1. Get a free account + token
1. Sign up at **databricks.com → Free Edition** (no cost, no card).
2. Generate a **personal access token**: User Settings → Developer → Access tokens → Generate.
3. Note your **workspace URL** (e.g. `https://dbc-xxxx.cloud.databricks.com`).

## 2. Easiest path — run the notebook
1. In the workspace: **Workspace → Import** → upload `notebooks/databricks_run.py`
   (Databricks recognizes the `# Databricks notebook source` header and imports it as a notebook).
2. Create a **Volume** (Catalog → Create → Volume), e.g. `main.default.ofs_raw`, and upload the
   three generated CSVs from `data/raw/`.
3. Set `RAW` / `LAKE` at the top of the notebook to your Volume paths.
4. Attach to the default cluster → **Run all**. You'll get the exceptions table + the
   "one screen of truth" summary as native Databricks displays.

## 3. Developer path — run `src/pipeline.py` from here via Databricks Connect
Lets Claude Code keep editing the code locally while it executes on a Databricks cluster.

```bash
pip install databricks-connect==15.4.*    # match your cluster's runtime
databricks configure --token              # paste workspace URL + token
# point Databricks Connect at your cluster, then:
python src/pipeline.py
```

(For Databricks Connect, swap the local `configure_spark_with_delta_pip` builder in
`src/pipeline.py` for `DatabricksSession.builder.getOrCreate()` — one import change; Delta is
already native on the cluster.)

## Portfolio finish
- Push this repo to **public GitHub**.
- Add 2–3 screenshots of the Databricks notebook output to the README.
- Now the résumé line *"data modeling and pipelines on Databricks and Snowflake"* is
  demonstrably true, with a link.

## Snowflake variant (optional, covers the other platform)
The same silver tables load into a Snowflake free trial; rebuild the gold reconciliation as SQL
or dbt models there. That backs the Snowflake half of the résumé too.
