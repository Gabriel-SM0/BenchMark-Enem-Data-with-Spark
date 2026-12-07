"""Spark analysis + performance experiments on ENEM 2025 microdata (local mode).

Business question: how do ENEM scores vary by school administrative type, school location (urban/rural) and state?
Engineering question: which Spark choices (format, partitions, joins, cache, AQE) matter?

Usage: python benchmark_enem.py path/to/RESULTADOS_2025.csv
"""
import csv
import ctypes
import json
import os
import platform
import statistics
import sys
import time

from pyspark.sql import SparkSession, functions as F

SCRIPT_START = time.perf_counter()

CSV_PATH = sys.argv[1]
PARQUET_PATH = "enem_parquet"
RUNS = 3
results = []

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = (
    SparkSession.builder.appName("enem-benchmark")
    .master("local[*]")
    .config("spark.driver.memory", "6g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

SCORE = ["NU_NOTA_CN", "NU_NOTA_CH", "NU_NOTA_LC", "NU_NOTA_MT", "NU_NOTA_REDACAO"]
NEEDED = ["SG_UF_PROVA", "TP_DEPENDENCIA_ADM_ESC", "TP_LOCALIZACAO_ESC"] + SCORE


def noop(df):
    df.write.format("noop").mode("overwrite").save()


def bench(name, make_df, setup=None):
    times = []
    for _ in range(RUNS):
        if setup:
            setup()
        df = make_df()
        t0 = time.perf_counter()
        noop(df)
        times.append(time.perf_counter() - t0)
    med = statistics.median(times)
    print(f"{name}: median {med:.2f}s runs={[round(t, 2) for t in times]}")
    results.append((name, round(med, 2)))


def clean(raw):
    df = raw.select(*NEEDED)
    for c in SCORE:
        df = df.withColumn(c, F.col(c).cast("double"))
    df = df.dropna(subset=SCORE)  # drops absent candidates
    return df.withColumn("nota_media", sum(F.col(c) for c in SCORE) / len(SCORE))


# ---------- Load CSV (semicolon, latin1) ----------
raw_csv = (
    spark.read.option("header", True).option("sep", ";").option("encoding", "ISO-8859-1").csv(CSV_PATH)
)
missing = [c for c in NEEDED if c not in raw_csv.columns]
if missing:
    print("Columns not found:", missing)
    print("Available columns:", raw_csv.columns)
    print("Check the data dictionary (Dicionário) shipped with the microdata and edit NEEDED.")
    sys.exit(1)

# ---------- Exp 1: CSV vs Parquet ----------
if not os.path.exists(PARQUET_PATH):
    t0 = time.perf_counter()
    raw_csv.write.mode("overwrite").parquet(PARQUET_PATH)
    t = time.perf_counter() - t0
    print(f"CSV -> Parquet conversion: {t:.2f}s")
    results.append(("convert CSV -> Parquet (one-off)", round(t, 2)))
raw_parquet = spark.read.parquet(PARQUET_PATH)

def by_uf(raw):
    return clean(raw).groupBy("SG_UF_PROVA").agg(F.avg("nota_media").alias("media"))

spark.conf.set("spark.sql.adaptive.enabled", "false")
bench("format | CSV", lambda: by_uf(raw_csv))
bench("format | Parquet", lambda: by_uf(raw_parquet))

enem = clean(raw_parquet)
total_candidates = enem.count()
print("Candidates with all scores:", total_candidates)

# ---------- Business analysis (answers the question) ----------
SCHOOL_LABELS = {"1": "1 - Federal", "2": "2 - Estadual", "3": "3 - Municipal", "4": "4 - Privada"}
LOC_LABELS = {"1": "1 - Urbana", "2": "2 - Rural"}

by_school = (
    enem.groupBy("TP_DEPENDENCIA_ADM_ESC")
    .agg(F.count("*").alias("n"), F.round(F.avg("nota_media"), 1).alias("media"))
    .orderBy("TP_DEPENDENCIA_ADM_ESC")
)
by_loc = (
    enem.groupBy("TP_LOCALIZACAO_ESC")
    .agg(F.count("*").alias("n"), F.round(F.avg("nota_media"), 1).alias("media"))
    .orderBy("TP_LOCALIZACAO_ESC")
)
by_state = (
    enem.groupBy("SG_UF_PROVA")
    .agg(F.count("*").alias("n"), F.round(F.avg("nota_media"), 1).alias("media"))
    .orderBy(F.desc("media"))
)

print("\n== Nota media por TP_DEPENDENCIA_ADM_ESC (1=Federal, 2=Estadual, 3=Municipal, 4=Privada) ==")
by_school.show()
print("== Nota media por TP_LOCALIZACAO_ESC (1=Urbana, 2=Rural) ==")
by_loc.show()
print("== Top 10 UFs por nota media ==")
by_state.show(10)

with open("business_results.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["category", "group", "candidates", "avg_score"])
    w.writerow(["summary", "total_candidates_with_all_scores", total_candidates, ""])
    for row in by_school.collect():
        key = str(row["TP_DEPENDENCIA_ADM_ESC"]) if row["TP_DEPENDENCIA_ADM_ESC"] is not None else "Not informed"
        w.writerow(["school_type", SCHOOL_LABELS.get(key, key), row["n"], row["media"]])
    for row in by_loc.collect():
        key = str(row["TP_LOCALIZACAO_ESC"]) if row["TP_LOCALIZACAO_ESC"] is not None else "Not informed"
        w.writerow(["school_location", LOC_LABELS.get(key, key), row["n"], row["media"]])
    for row in by_state.collect():
        w.writerow(["state_uf", row["SG_UF_PROVA"], row["n"], row["media"]])
print("Saved business_results.csv")

# ---------- Exp 2: shuffle partitions ----------
def agg_school_loc():
    return enem.groupBy("SG_UF_PROVA", "TP_DEPENDENCIA_ADM_ESC", "TP_LOCALIZACAO_ESC").agg(F.avg("nota_media"), F.count("*"))

for n in (200, 32, 8):
    bench(f"groupBy | shuffle.partitions={n}", agg_school_loc,
          setup=lambda n=n: spark.conf.set("spark.sql.shuffle.partitions", str(n)))

# ---------- Exp 3: sort-merge vs broadcast join (small UF -> regiao table) ----------
REGIOES = {
    "Norte": ["AC", "AM", "AP", "PA", "RO", "RR", "TO"],
    "Nordeste": ["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"],
    "Centro-Oeste": ["DF", "GO", "MS", "MT"],
    "Sudeste": ["ES", "MG", "RJ", "SP"],
    "Sul": ["PR", "RS", "SC"],
}
# Build small lookup table via SQL VALUES (LocalTableScan in JVM) instead of
# spark.createDataFrame(python_list) to avoid Python worker startup overhead (~8-9s on Windows).
_uf_values = ",".join(
    f"('{uf}','{r}')" for r, ufs in REGIOES.items() for uf in ufs
)
uf_regiao = spark.sql(f"SELECT * FROM VALUES {_uf_values} AS t(SG_UF_PROVA, regiao)")
spark.conf.set("spark.sql.shuffle.partitions", "32")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

def join_df(use_broadcast):
    d = F.broadcast(uf_regiao) if use_broadcast else uf_regiao
    return enem.join(d, "SG_UF_PROVA").groupBy("regiao").agg(F.avg("nota_media").alias("media"))

bench("join | sort-merge", lambda: join_df(False))
bench("join | broadcast", lambda: join_df(True))
print("\n--- Plan: sort-merge ---"); join_df(False).explain()
print("\n--- Plan: broadcast ---"); join_df(True).explain()

# ---------- Exp 4: cache vs recompute ----------
def three_queries(df):
    noop(df.groupBy("SG_UF_PROVA").agg(F.avg("nota_media")))
    noop(df.groupBy("TP_DEPENDENCIA_ADM_ESC").agg(F.avg("NU_NOTA_REDACAO")))
    noop(df.groupBy("TP_LOCALIZACAO_ESC").agg(F.avg("NU_NOTA_MT")))

def timed_multi(name, prep):
    times = []
    for _ in range(RUNS):
        spark.catalog.clearCache()
        df = prep()
        t0 = time.perf_counter()
        three_queries(df)
        times.append(time.perf_counter() - t0)
        df.unpersist()
    med = statistics.median(times)
    print(f"{name}: median {med:.2f}s runs={[round(t, 2) for t in times]}")
    results.append((name, round(med, 2)))

timed_multi("3 queries | no cache", lambda: clean(raw_parquet))
timed_multi("3 queries | cache()", lambda: clean(raw_parquet).cache())

# ---------- Exp 5: AQE (SP concentrates many candidates: skewed keys) ----------
spark.conf.set("spark.sql.shuffle.partitions", "200")
def skewed():
    return enem.groupBy("SG_UF_PROVA", "TP_LOCALIZACAO_ESC").agg(F.avg("nota_media"), F.count("*"))
spark.conf.set("spark.sql.adaptive.enabled", "false")
bench("groupBy UF,LOC | AQE off", skewed)
spark.conf.set("spark.sql.adaptive.enabled", "true")
bench("groupBy UF,LOC | AQE on", skewed)

with open("results.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["experiment", "median_seconds"])
    w.writerows(results)


def get_machine_info():
    cpu_model = platform.processor()
    ram_gb = None
    if os.name == "nt":
        try:
            import winreg
            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0") as k:
                cpu_model = winreg.QueryValueEx(k, "ProcessorNameString")[0].strip()
        except OSError:
            pass
        try:
            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]
            mem = MEMORYSTATUSEX()
            mem.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(mem)):
                ram_gb = round(mem.ullTotalPhys / (1024 ** 3), 2)
        except Exception:
            pass
    return cpu_model, ram_gb


cpu_model, ram_gb = get_machine_info()
run_metadata = {
    "os": platform.platform(),
    "cpu_model": cpu_model,
    "cpu_logical_cores": os.cpu_count(),
    "ram_total_gb": ram_gb,
    "python_version": platform.python_version(),
    "java_version": spark.sparkContext._jvm.System.getProperty("java.version"),
    "spark_version": spark.version,
    "driver_memory": spark.conf.get("spark.driver.memory"),
    "rows_after_cleaning": total_candidates,
    "total_runtime_seconds": round(time.perf_counter() - SCRIPT_START, 2),
}
with open("run_metadata.json", "w", encoding="utf-8") as f:
    json.dump(run_metadata, f, indent=2, ensure_ascii=False)

print("\nSaved results.csv, business_results.csv, and run_metadata.json. Spark UI: http://localhost:4040")
input("Press Enter to close Spark (keeps the UI alive for screenshots)...")
spark.stop()
