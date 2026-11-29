from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.master("local[*]")              # use every core on this machine
    .appName("openfda-spark")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # overwrite only the partitions we write
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# 1. READ: JSON Lines from landing_jsonl/ (one report per line, pruned to needed fields)
raw = spark.read.json("landing_jsonl/*.jsonl")
reports = raw   # each JSONL line is already one report
print("Raw report records:", reports.count())

# 2. DEDUP: keep the latest version of each report (a window function = a shuffle)
w = Window.partitionBy("safetyreportid").orderBy(F.col("safetyreportversion").cast("int").desc())
latest = (
    reports.withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .drop("rn")
    .withColumn("receive_date", F.to_date("receivedate", "yyyyMMdd"))
)
# latest.cache()  # removed: too big to cache in local memory
print("After keeping latest versions:", latest.count())

# 3. CHILD TABLES: one row per drug, one row per reaction
drugs = latest.select(
    F.col("safetyreportid").alias("safety_report_id"),
    "receive_date",
    F.posexplode("patient.drug").alias("drug_seq", "drug"),
).select(
    "safety_report_id", "receive_date", "drug_seq",
    F.upper(F.trim("drug.medicinalproduct")).alias("product"),
    F.col("drug.drugcharacterization").alias("role_code"),
    F.col("drug.openfda.generic_name")[0].alias("generic_name"),
)

reactions = latest.select(
    F.col("safetyreportid").alias("safety_report_id"),
    "receive_date",
    F.explode("patient.reaction").alias("reaction"),
).select("safety_report_id", "receive_date", F.col("reaction.reactionmeddrapt").alias("reaction"))

print("Drug rows:", drugs.count(), "| Reaction rows:", reactions.count())

# 4. WRITE: partitioned Parquet, same layout as your reports table
drugs.write.mode("overwrite").partitionBy("receive_date").parquet("lake/drugs")
reactions.write.mode("overwrite").partitionBy("receive_date").parquet("lake/reactions")

# 5. ANALYZE: a small lookup table joined with a BROADCAST (no shuffle of the big side)
roles = spark.createDataFrame(
    [("1", "suspect"), ("2", "concomitant"), ("3", "interacting")], ["role_code", "role"]
)
top_suspects = (
    drugs.join(F.broadcast(roles), "role_code", "left")
    .filter("role = 'suspect'")
    .groupBy("product")
    .agg(F.countDistinct("safety_report_id").alias("reports"))
    .orderBy(F.desc("reports"))
    .limit(10)
)
print("\nTop 10 suspect drugs by number of reports:")
top_suspects.show(truncate=False)

print("Top 10 reactions:")
reactions.groupBy("reaction").count().orderBy(F.desc("count")).limit(10).show(truncate=False)

# 6. READ THE PLAN: look for 'Exchange' (a shuffle) and 'BroadcastHashJoin'
print("Query plan for the top-suspects query:")
top_suspects.explain()

spark.stop()
