"""Isolate the join overhead: does the way the small table is built matter?

Usage: python join_test.py enem_parquet
Compares (small table built from a Python list vs SQL VALUES) x (sort-merge vs broadcast),
plus a no-join aggregation as reference. 3 runs each, median reported.
"""
import statistics
import sys
import time

from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("join-test").master("local[*]")
         .config("spark.driver.memory", "6g").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "32")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

SCORE = ["NU_NOTA_CN", "NU_NOTA_CH", "NU_NOTA_LC", "NU_NOTA_MT", "NU_NOTA_REDACAO"]
df = spark.read.parquet(sys.argv[1]).select("SG_UF_PROVA", *SCORE)
for c in SCORE:
    df = df.withColumn(c, F.col(c).cast("double"))
enem = df.dropna(subset=SCORE).withColumn("nota_media", sum(F.col(c) for c in SCORE) / len(SCORE))

REG = {"Norte": ["AC", "AM", "AP", "PA", "RO", "RR", "TO"],
       "Nordeste": ["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"],
       "Centro-Oeste": ["DF", "GO", "MS", "MT"], "Sudeste": ["ES", "MG", "RJ", "SP"],
       "Sul": ["PR", "RS", "SC"]}
rows = [(uf, r) for r, ufs in REG.items() for uf in ufs]
dim_python = spark.createDataFrame(rows, ["SG_UF_PROVA", "regiao"])
values = ",".join(f"('{uf}','{r}')" for uf, r in rows)
dim_sql = spark.sql(f"SELECT * FROM VALUES {values} AS t(SG_UF_PROVA, regiao)")


def timeit(name, make_df):
    ts = []
    for _ in range(3):
        d = make_df()
        t0 = time.perf_counter()
        d.write.format("noop").mode("overwrite").save()
        ts.append(time.perf_counter() - t0)
    print(f"{name:45s} median {statistics.median(ts):5.2f}s runs={[round(t, 2) for t in ts]}")


timeit("no join (groupBy UF)", lambda: enem.groupBy("SG_UF_PROVA").agg(F.avg("nota_media")))
for label, dim in (("python list", dim_python), ("SQL VALUES", dim_sql)):
    for strat, wrap in (("sort-merge", lambda d: d), ("broadcast", F.broadcast)):
        timeit(f"join | dim={label} | {strat}",
               lambda dim=dim, wrap=wrap: enem.join(wrap(dim), "SG_UF_PROVA").groupBy("regiao").agg(F.avg("nota_media")))
dim_sql.explain()
