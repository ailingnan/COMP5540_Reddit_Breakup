# E1 scalability benchmark: one Spark local[n] session per run of this script
import argparse, csv, os, socket, time, datetime, shutil
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--job", choices=["label", "join"], required=True)
ap.add_argument("--cores", type=int, required=True)
ap.add_argument("--fracs", default="0.25,0.5,1.0")
ap.add_argument("--reps", type=int, default=3)
ap.add_argument("--out", default=os.path.expanduser("~/ra/e1_results.csv"))
a = ap.parse_args()

HOME = os.path.expanduser("~/ra")
SCR = os.environ.get("TMPDIR") or "/tmp"
scratch = os.path.join(SCR, f"e1_{a.job}_{a.cores}_{os.getpid()}")

spark = (SparkSession.builder.master(f"local[{a.cores}]").appName(f"E1-{a.job}-{a.cores}")
         .config("spark.driver.memory", "48g")
         .config("spark.sql.shuffle.partitions", "200")   # kept fixed so only the core count changes
         .config("spark.local.dir", SCR)
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Break-up advice rules V3 (identical to the mid-term version, incl. its two patches)
BU = (r"\b(break up with (him|her|them|this|that|your|the|one|bf|gf|boyfriend|girlfriend|husband|wife)"
      r"|(should|need to|have to|must|gotta|better) (just )?(break up|leave(?! it)|dump|divorce|end it|end things|run)"
      r"|(i[’']?d|i would) (definitely |honestly |just |probably )?(break up|leave|dump|end it|run)"
      r"|(just )?leave (him|her)(?! alone)|leave now"
      r"|dump (him|her|this|that|the|both)|dump (his|her) ass|divorce (him|her)|file for divorce"
      r"|cut (him|her) off(?! financially)|cut ties with (him|her|them|both)|break it off"
      r"|end (things|the relationship)|you deserve better|better off without (him|her)|lawyer up"
      r"|get (the hell )?out of (there|that relationship|this relationship)|get out (now|while you can)"
      r"|run away|run,? don[’']?t walk)\b"
      r"|(?<!long )(?<!the )\brun[.!]"
      r"|^\W*(leave|run)\W*(\n|$)")
NEG = (r"\b(don[’']?t|do not|shouldn[’']?t|should not|wouldn[’']?t|would not|never|no need to|not)"
       r"\s+(\w+\s+){0,3}(break up|break it off|leave|dump|divorce|end it|end things|end the relationship|run)\w*")

def subset(df, f):
    """Deterministic, nested subsets: the 25% subset is contained in the 50% subset, etc."""
    return df if f >= 1 else df.filter((F.abs(F.hash("id")) % 10000) < int(f * 10000))

if a.job == "label":
    C = spark.read.parquet(f"{HOME}/comments_top_v4").select("id", "post_id", "body")
    def run(f):
        (subset(C, f)
           .withColumn("b_clean", F.regexp_replace(F.lower("body"), NEG, " "))
           .withColumn("bu", F.col("b_clean").rlike(BU))
           .select("id", "post_id", "bu")
           .write.mode("overwrite").parquet(scratch))
else:
    CT = spark.read.parquet(f"{HOME}/comments_top_v4").select("id", "post_id", "author", "bu_v3")
    P = (spark.read.parquet(f"{HOME}/posts_v3").filter(~F.col("title_deleted"))
           .select(F.col("id").alias("post_id"), F.col("author").alias("op"), "topics", "rel_types", "people"))
    def run(f):
        (subset(CT, f).join(P, "post_id")
           .filter(~((F.col("author") == F.col("op")) & (F.col("author") != "[deleted]")))
           .write.mode("overwrite").parquet(scratch))

run(0.05)   # warm-up, not timed (loads the JVM code and fills the file cache)

new = not os.path.exists(a.out)
with open(a.out, "a", newline="") as fh:
    w = csv.writer(fh)
    if new:
        w.writerow(["job", "cores", "frac", "rep", "seconds", "rows_out", "host", "spark", "timestamp"])
    for f in [float(x) for x in a.fracs.split(",")]:
        for r in range(1, a.reps + 1):
            t0 = time.time(); run(f); dt = time.time() - t0
            rows = spark.read.parquet(scratch).count()          # check only, not timed
            w.writerow([a.job, a.cores, f, r, round(dt, 2), rows, socket.gethostname(), spark.version,
                        datetime.datetime.now().isoformat(timespec="seconds")])
            fh.flush()
            print(f"{a.job} cores={a.cores} frac={f} rep={r}: {dt:.1f}s rows={rows}", flush=True)

shutil.rmtree(scratch, ignore_errors=True)
spark.stop()
