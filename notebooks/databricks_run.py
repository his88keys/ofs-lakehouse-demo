# Databricks notebook source
# MAGIC %md
# MAGIC # OFS Lakehouse — Field Ticket ↔ Invoice ↔ Payroll Reconciliation
# MAGIC Medallion pipeline (bronze → silver → gold) on Databricks.
# MAGIC Delta is native here — no `configure_spark_with_delta_pip` needed; `spark` is provided.
# MAGIC
# MAGIC **Setup:** upload `field_tickets.csv`, `invoices.csv`, `payroll.csv` to a Volume or DBFS
# MAGIC (e.g. `/Volumes/main/default/ofs_raw/`) and set `RAW` below.

# COMMAND ----------

from pyspark.sql import functions as F

RAW = "/Volumes/main/default/ofs_raw"          # <-- where you uploaded the CSVs
LAKE = "/Volumes/main/default/ofs_lake"        # <-- gold/silver/bronze land here
WAGE_PER_HR = 78.0

# COMMAND ----------
# MAGIC %md ## Bronze — land raw CSV as Delta

# COMMAND ----------

for name in ("field_tickets", "invoices", "payroll"):
    df = spark.read.option("header", True).csv(f"{RAW}/{name}.csv")
    df.write.format("delta").mode("overwrite").save(f"{LAKE}/bronze/{name}")
    print(f"bronze/{name}: {df.count()} rows")

# COMMAND ----------
# MAGIC %md ## Silver — conform types, dedupe

# COMMAND ----------

tickets = (spark.read.format("delta").load(f"{LAKE}/bronze/field_tickets")
           .withColumn("job_date", F.to_date("job_date"))
           .withColumn("lem_hours", F.col("lem_hours").cast("double"))
           .withColumn("amount", F.col("amount").cast("double"))
           .withColumn("signed", F.col("signed") == F.lit("true"))
           .withColumn("afe_code", F.when(F.trim("afe_code") == "", None).otherwise(F.col("afe_code")))
           .dropDuplicates(["ticket_id"]))
invoices = (spark.read.format("delta").load(f"{LAKE}/bronze/invoices")
            .withColumn("invoice_date", F.to_date("invoice_date"))
            .withColumn("amount_billed", F.col("amount_billed").cast("double"))
            .dropDuplicates(["invoice_id"]))
payroll = (spark.read.format("delta").load(f"{LAKE}/bronze/payroll")
           .withColumn("job_date", F.to_date("job_date"))
           .withColumn("hours_paid", F.col("hours_paid").cast("double"))
           .withColumn("wage_cost", F.col("wage_cost").cast("double"))
           .dropDuplicates(["payroll_id"]))

for name, df in (("field_tickets", tickets), ("invoices", invoices), ("payroll", payroll)):
    df.write.format("delta").mode("overwrite").save(f"{LAKE}/silver/{name}")

# COMMAND ----------
# MAGIC %md ## Gold — reconcile + surface $ leakage

# COMMAND ----------

billed_ids = invoices.select("ticket_id").distinct()

unbilled = (tickets.filter(F.col("signed") == True).join(billed_ids, "ticket_id", "left_anti")
            .select(F.lit("unbilled_signed_ticket").alias("category"), "ticket_id",
                    F.concat_ws(" · ", "lease_id", "equipment").alias("detail"),
                    F.col("amount").alias("dollars")))

mismatch = (tickets.join(invoices, "ticket_id", "inner")
            .filter(F.abs(F.col("amount") - F.col("amount_billed")) > F.lit(0.01))
            .select(F.lit("amount_mismatch").alias("category"), "ticket_id",
                    F.concat(F.lit("ticket $"), F.round("amount", 2), F.lit(" vs invoice $"), F.round("amount_billed", 2)).alias("detail"),
                    F.round(F.col("amount_billed") - F.col("amount"), 2).alias("dollars")))

ap_risk = (tickets.filter(F.col("afe_code").isNull() | (F.col("signed") == False))
           .select(F.lit("missing_afe_or_unsigned").alias("category"), "ticket_id",
                   F.when(F.col("afe_code").isNull(), F.lit("no AFE code")).otherwise(F.lit("unsigned")).alias("detail"),
                   F.col("amount").alias("dollars")))

paid = payroll.groupBy("crew", "job_date").agg(F.sum("hours_paid").alias("hrs_paid"))
billed_hrs = tickets.groupBy("crew", "job_date").agg(F.sum("lem_hours").alias("hrs_billed"))
labor_gap = (paid.join(billed_hrs, ["crew", "job_date"], "left")
             .withColumn("hrs_billed", F.coalesce("hrs_billed", F.lit(0.0)))
             .withColumn("gap", F.round(F.col("hrs_paid") - F.col("hrs_billed"), 1)).filter(F.col("gap") > 0)
             .select(F.lit("labor_hours_gap").alias("category"),
                     F.concat_ws(" ", "crew", "job_date").alias("ticket_id"),
                     F.concat(F.col("gap"), F.lit(" hrs paid not billed")).alias("detail"),
                     F.round(F.col("gap") * F.lit(WAGE_PER_HR), 2).alias("dollars")))

exceptions = unbilled.unionByName(mismatch).unionByName(ap_risk).unionByName(labor_gap)
exceptions.write.format("delta").mode("overwrite").save(f"{LAKE}/gold/exceptions")

display(exceptions.orderBy(F.desc("dollars")))

# COMMAND ----------
# MAGIC %md ## One screen of truth

# COMMAND ----------

display(exceptions.groupBy("category").agg(
    F.count("*").alias("count"),
    F.round(F.sum(F.abs("dollars")), 0).alias("dollars_at_risk")
).orderBy(F.desc("dollars_at_risk")))
