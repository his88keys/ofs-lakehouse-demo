"""OFS Lakehouse — medallion pipeline (PySpark + Delta Lake).

bronze  : land raw CSV as Delta, untouched (schema-on-read, immutable)
silver  : conform types, dedupe, shared keys
gold    : reconcile field tickets <-> invoices <-> payroll, surface $ leakage

Runs locally (Delta on the local filesystem) with no Databricks account.
The same logic runs on Databricks Free Edition — see notebooks/databricks_run.py.

    pip install -r requirements.txt
    python data/generate_sample_data.py
    python src/pipeline.py
"""
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from delta import configure_spark_with_delta_pip

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
LAKE = ROOT / "data" / "lake"
WAGE_PER_HR = 78.0


def spark_session() -> SparkSession:
    builder = (
        SparkSession.builder.appName("ofs-lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def delta_path(layer: str, table: str) -> str:
    return str(LAKE / layer / table)


# ── BRONZE ────────────────────────────────────────────────────────────────────
def build_bronze(spark):
    for name in ("field_tickets", "invoices", "payroll"):
        df = spark.read.option("header", True).csv(str(RAW / f"{name}.csv"))
        df.write.format("delta").mode("overwrite").save(delta_path("bronze", name))
        print(f"  bronze/{name}: {df.count()} rows")


# ── SILVER ────────────────────────────────────────────────────────────────────
def build_silver(spark):
    tickets = (
        spark.read.format("delta").load(delta_path("bronze", "field_tickets"))
        .withColumn("job_date", F.to_date("job_date"))
        .withColumn("lem_hours", F.col("lem_hours").cast("double"))
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("signed", F.col("signed") == F.lit("true"))
        .withColumn("afe_code", F.when(F.trim(F.col("afe_code")) == "", None).otherwise(F.col("afe_code")))
        .dropDuplicates(["ticket_id"])
    )
    invoices = (
        spark.read.format("delta").load(delta_path("bronze", "invoices"))
        .withColumn("invoice_date", F.to_date("invoice_date"))
        .withColumn("amount_billed", F.col("amount_billed").cast("double"))
        .dropDuplicates(["invoice_id"])
    )
    payroll = (
        spark.read.format("delta").load(delta_path("bronze", "payroll"))
        .withColumn("job_date", F.to_date("job_date"))
        .withColumn("hours_paid", F.col("hours_paid").cast("double"))
        .withColumn("wage_cost", F.col("wage_cost").cast("double"))
        .dropDuplicates(["payroll_id"])
    )
    for name, df in (("field_tickets", tickets), ("invoices", invoices), ("payroll", payroll)):
        df.write.format("delta").mode("overwrite").save(delta_path("silver", name))
        print(f"  silver/{name}: {df.count()} rows")


# ── GOLD ──────────────────────────────────────────────────────────────────────
def build_gold(spark):
    tickets = spark.read.format("delta").load(delta_path("silver", "field_tickets"))
    invoices = spark.read.format("delta").load(delta_path("silver", "invoices"))
    payroll = spark.read.format("delta").load(delta_path("silver", "payroll"))

    # 1) Unbilled signed tickets — revenue at risk
    billed_ids = invoices.select("ticket_id").distinct()
    unbilled = (
        tickets.filter(F.col("signed") == True)
        .join(billed_ids, "ticket_id", "left_anti")
        .select(
            F.lit("unbilled_signed_ticket").alias("category"),
            "ticket_id",
            F.concat_ws(" · ", "lease_id", "equipment").alias("detail"),
            F.col("amount").alias("dollars"),
        )
    )

    # 2) Ticket vs invoice amount mismatch — billing errors
    mismatch = (
        tickets.join(invoices, "ticket_id", "inner")
        .filter(F.abs(F.col("amount") - F.col("amount_billed")) > F.lit(0.01))
        .select(
            F.lit("amount_mismatch").alias("category"),
            "ticket_id",
            F.concat(F.lit("ticket $"), F.round("amount", 2), F.lit(" vs invoice $"), F.round("amount_billed", 2)).alias("detail"),
            F.round(F.col("amount_billed") - F.col("amount"), 2).alias("dollars"),
        )
    )

    # 3) Missing AFE or unsigned — will bounce from operator AP
    ap_risk = (
        tickets.filter(F.col("afe_code").isNull() | (F.col("signed") == False))
        .select(
            F.lit("missing_afe_or_unsigned").alias("category"),
            "ticket_id",
            F.when(F.col("afe_code").isNull() & (F.col("signed") == False), F.lit("no AFE + unsigned"))
             .when(F.col("afe_code").isNull(), F.lit("no AFE code"))
             .otherwise(F.lit("unsigned")).alias("detail"),
            F.col("amount").alias("dollars"),
        )
    )

    # 4) Payroll hours vs billed LEM hours, per crew + day — labor not recovered
    paid = payroll.groupBy("crew", "job_date").agg(F.sum("hours_paid").alias("hrs_paid"))
    billed_hrs = tickets.groupBy("crew", "job_date").agg(F.sum("lem_hours").alias("hrs_billed"))
    labor_gap = (
        paid.join(billed_hrs, ["crew", "job_date"], "left")
        .withColumn("hrs_billed", F.coalesce("hrs_billed", F.lit(0.0)))
        .withColumn("gap", F.round(F.col("hrs_paid") - F.col("hrs_billed"), 1))
        .filter(F.col("gap") > 0)
        .select(
            F.lit("labor_hours_gap").alias("category"),
            F.concat_ws(" ", "crew", "job_date").alias("ticket_id"),
            F.concat(F.col("gap"), F.lit(" hrs paid not billed")).alias("detail"),
            F.round(F.col("gap") * F.lit(WAGE_PER_HR), 2).alias("dollars"),
        )
    )

    exceptions = unbilled.unionByName(mismatch).unionByName(ap_risk).unionByName(labor_gap)
    exceptions.write.format("delta").mode("overwrite").save(delta_path("gold", "exceptions"))

    # DSO — avg days from job to invoice
    dso = (
        tickets.join(invoices, "ticket_id", "inner")
        .select(F.datediff("invoice_date", "job_date").alias("dso"))
        .agg(F.round(F.avg("dso"), 1).alias("avg_dso"))
        .collect()[0]["avg_dso"]
    )

    # Recon summary (single-row gold table) + console print
    def agg(df):
        r = df.agg(F.count("*").alias("n"), F.round(F.sum(F.abs("dollars")), 2).alias("d")).collect()[0]
        return r["n"], (r["d"] or 0.0)

    n_unb, d_unb = agg(unbilled)
    n_mis, d_mis = agg(mismatch)
    n_ap, d_ap = agg(ap_risk)
    n_lab, d_lab = agg(labor_gap)

    summary = spark.createDataFrame(
        [(n_unb, d_unb, n_mis, d_mis, n_ap, d_ap, n_lab, d_lab, float(dso or 0.0))],
        ["unbilled_n", "unbilled_$", "mismatch_n", "mismatch_$",
         "ap_risk_n", "ap_risk_$", "labor_gap_n", "labor_gap_$", "avg_dso_days"],
    )
    summary.write.format("delta").mode("overwrite").save(delta_path("gold", "recon_summary"))

    print("\n=== OFS RECONCILIATION SUMMARY ===")
    print(f"Unbilled signed tickets:          {n_unb:>3}   (${d_unb:,.0f} revenue at risk)")
    print(f"Ticket/invoice amount mismatch:   {n_mis:>3}   (${d_mis:,.0f} net billing error)")
    print(f"Tickets missing AFE / unsigned:   {n_ap:>3}   (${d_ap:,.0f} at AP-rejection risk)")
    print(f"Payroll hours billed vs paid gap: {n_lab:>3}   (${d_lab:,.0f} labor not recovered)")
    print(f"Avg DSO (job -> invoice):         {dso:>5} days")
    print(f"\nTotal exposure surfaced: ${d_unb + d_mis + d_ap + d_lab:,.0f}")
    print(f"Gold Delta tables -> {LAKE / 'gold'}\n")


def main():
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print("\n[1/3] BRONZE — landing raw");  build_bronze(spark)
    print("[2/3] SILVER — conforming");     build_silver(spark)
    print("[3/3] GOLD — reconciling");      build_gold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
