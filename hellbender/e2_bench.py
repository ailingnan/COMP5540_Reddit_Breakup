# E2 storage-layout benchmark: CSV vs. flat Parquet vs. year-partitioned Parquet
import os, csv, time, json, socket, datetime, urllib.request
from pyspark.sql import SparkSession, functions as F, types as T

CORES = int(os.environ.get("E2_CORES", "8"))
REPS = int(os.environ.get("E2_REPS", "3"))
HOME = os.path.expanduser("~/ra")
OUT = os.path.join(HOME, "e2")
RES = os.path.join(HOME, "e2_results.csv")

spark = (SparkSession.builder.master(f"local[{CORES}]").appName("E2")
         .config("spark.driver.memory", "32g")
         .config("spark.local.dir", os.environ.get("TMPDIR") or "/tmp")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
UI = spark.sparkContext.uiWebUrl
APP = spark.sparkContext.applicationId

def stage_io():
    """Total input bytes / records over all finished stages (Spark UI REST API)."""
    st = json.load(urllib.request.urlopen(f"{UI}/api/v1/applications/{APP}/stages?status=complete"))
    return sum(s.get("inputBytes", 0) for s in st), sum(s.get("inputRecords", 0) for s in st)

def size_of(path):
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(path) for f in fs)

new = not os.path.exists(RES)
fh = open(RES, "a", newline=""); w = csv.writer(fh)
if new:
    w.writerow(["kind", "format", "query", "rep", "seconds", "input_bytes", "input_records",
                "result_rows", "size_bytes", "cores", "host", "timestamp"])
def log(*row):
    w.writerow(list(row) + [CORES, socket.gethostname(), datetime.datetime.now().isoformat(timespec="seconds")])
    fh.flush(); print(row, flush=True)

# ---------- 1) write the same data in three layouts ----------
cols = ["id", "post_id", "author", "score", "year", "hour", "bu_v3", "body"]
src = spark.read.parquet(f"{HOME}/comments_top_v4").select(*cols)
SCHEMA = T.StructType([T.StructField("id", T.StringType()), T.StructField("post_id", T.StringType()),
                       T.StructField("author", T.StringType()), T.StructField("score", T.IntegerType()),
                       T.StructField("year", T.IntegerType()), T.StructField("hour", T.IntegerType()),
                       T.StructField("bu_v3", T.BooleanType()), T.StructField("body", T.StringType())])
paths = {"csv": f"{OUT}/csv", "parquet_flat": f"{OUT}/parquet_flat", "parquet_by_year": f"{OUT}/parquet_by_year"}
writers = {
    "csv":             lambda: src.write.mode("overwrite").option("header", True).option("escape", '"').csv(paths["csv"]),
    "parquet_flat":    lambda: src.write.mode("overwrite").parquet(paths["parquet_flat"]),
    "parquet_by_year": lambda: src.repartition("year").write.mode("overwrite").partitionBy("year").parquet(paths["parquet_by_year"]),
}
for fmt, wr in writers.items():
    t0 = time.time(); wr(); dt = time.time() - t0
    log("write", fmt, "", 1, round(dt, 2), "", "", "", size_of(paths[fmt]))

def load(fmt):
    if fmt == "csv":
        return (spark.read.option("header", True).option("escape", '"').option("multiLine", True)
                     .schema(SCHEMA).csv(paths["csv"]))
    return spark.read.parquet(paths[fmt])

# ---------- 2) the same three queries on each layout ----------
QUERIES = {
    "one_year_2012":       lambda d: d.filter(F.col("year") == 2012),
    "three_years_2020_22": lambda d: d.filter(F.col("year").between(2020, 2022)),
    "all_years":           lambda d: d,
}
def run(fmt, q):
    return (QUERIES[q](load(fmt)).groupBy("year")
              .agg(F.count("*").alias("n"), F.avg(F.col("bu_v3").cast("int")).alias("rate")).collect())

for fmt in paths:
    run(fmt, "one_year_2012")                        # warm-up, not logged
    for q in QUERIES:
        for r in range(1, REPS + 1):
            b0, n0 = stage_io(); t0 = time.time()
            res = run(fmt, q)
            dt = time.time() - t0; time.sleep(1); b1, n1 = stage_io()
            log("query", fmt, q, r, round(dt, 2), b1 - b0, n1 - n0, sum(x["n"] for x in res), "")

fh.close(); spark.stop()
