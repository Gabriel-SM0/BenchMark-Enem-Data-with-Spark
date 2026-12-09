# ENEM Microdata with Apache Spark: Analysis & Performance Tuning

**Description:** PySpark analysis and performance tuning benchmark on 3.24M ENEM 2025 records: Parquet, shuffle partitions, broadcast joins, caching and AQE.

> **Business question:** How do ENEM 2025 scores vary by school administrative type, school location (urban/rural) and state?
> **Engineering question:** Which Spark choices (file format, shuffle partitions, join strategy, caching, AQE) change runtime the most?

The ENEM data is the testbed. The goal of the project is to understand how Spark distributes and moves data, and to measure how each tuning decision affects execution time, using `explain()` and the Spark UI.

---

## Setup

1. Download **Microdados do ENEM** from [INEP](https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/enem) and extract the CSV from `DADOS/` (the data dictionary is in `DICIONARIO/`).
2. Install PySpark (requires **Java 11 or 17**) and run:

```bash
pip install pyspark
python benchmark_enem.py microdados_enem_2025/DADOS/RESULTADOS_2025.csv
```

### Windows notes
- If you have several JDKs installed, run `.\run.ps1 "path\to\RESULTADOS_2025.csv"`. The script points `JAVA_HOME` to Java 17 for that session only, so the system default is untouched.
- Local Spark on Windows needs Hadoop native binaries (`winutils.exe` and `hadoop.dll` in `HADOOP_HOME\bin`) and `PYSPARK_PYTHON` pointing to the virtual environment's Python (the script sets it).
- A "Missing Python executable ... defaulting to SPARK_HOME" warning may appear at startup. The benchmark ran normally: it uses only built-in Spark functions (no Python UDFs) and builds its small lookup table with SQL VALUES, so Python workers are not involved in query execution (see the join investigation below).

### Output files
`results.csv` (timings), `business_results.csv` (analysis), `run_metadata.json` (machine and versions). `join_test.py` is a separate script for the join investigation.

---

## Experiments

Each benchmark forces execution with the `noop` sink, runs **3 repetitions** and reports the **median**. Experiments 1-4 run with **AQE disabled** so each setting is measured on its own; AQE is evaluated separately in experiment 5.

| # | Experiment | What is tested |
| :-: | :--- | :--- |
| 1 | **CSV vs. Parquet** | Same aggregation on both formats (+ one-off CSV -> Parquet conversion) |
| 2 | **Shuffle partitions** | `spark.sql.shuffle.partitions` = `200`, `32`, `8` on a multi-key `groupBy` |
| 3 | **Join strategy** | Sort-merge vs. broadcast join with a 27-row `UF -> region` table (built with SQL `VALUES`), comparing `explain()` plans |
| 4 | **Caching** | `cache()` vs. recompute across three sequential queries |
| 5 | **AQE** | Adaptive Query Execution on vs. off on a multi-key `groupBy` with the default 200 shuffle partitions |

---

## Findings (Business)

Analysis of **3,244,348** candidates with all five ENEM 2025 scores (`business_results.csv`). These are descriptive averages: they show **correlation, not causation**, since family income and student profile are not controlled for.

### Average score by school administrative type (`TP_DEPENDENCIA_ADM_ESC`)

| School type | Candidates | Avg. score |
| :--- | ---: | ---: |
| 4 - Private | 252,092 | **610.5** |
| 1 - Federal | 68,463 | 583.5 |
| 3 - Municipal | 6,602 | 540.0 |
| Not informed (null) | 1,955,863 | 536.7 |
| 2 - State | 961,328 | 497.1 |

- Private schools average **113.4 points** above State schools; Federal schools average **86.4 points** above State schools.
- The field is empty for ~60% of candidates, so school-type and location comparisons cover only ~40% of the sample. The empty group appears to correspond to candidates not currently enrolled (e.g. prior graduates); this was not verified against the data dictionary.

### Average score by school location (`TP_LOCALIZACAO_ESC`)

| Location | Candidates | Avg. score |
| :--- | ---: | ---: |
| 1 - Urban | 1,225,900 | 526.2 |
| 2 - Rural | 62,585 | 483.3 |
| Not informed (null) | 1,955,863 | 536.7 |

- Urban schools average **42.9 points** above rural schools.

### Top 10 states by average score (`SG_UF_PROVA`)

| Rank | UF | Candidates | Avg. score |
| :-: | :--- | ---: | ---: |
| 1 | SP | 511,757 | 557.9 |
| 2 | DF | 56,633 | 556.8 |
| 3 | SC | 72,924 | 555.8 |
| 4 | MG | 307,991 | 553.6 |
| 5 | RS | 121,437 | 552.7 |
| 6 | ES | 56,380 | 548.9 |
| 7 | RJ | 221,151 | 547.7 |
| 8 | PR | 132,004 | 544.9 |
| 9 | GO | 109,987 | 539.1 |
| 10 | RN | 81,832 | 533.1 |

- The top 8 states are all in the Southeast, South or the Federal District. The lowest averages are in the North/Northeast (MA 495.6, PA 493.8, AM 489.1), a **68.8-point** gap between the highest and lowest state.

---

## Results (Engineering)

**Environment** (`run_metadata.json`): Intel Core i5-1334U (12 logical cores) | 15.63 GB RAM | Spark 4.3.0 (`local[*]`, 6 GB driver memory) | Java 17.0.21.1 | Python 3.11.9 | 3,244,348 rows after cleaning

| Experiment | Runs (s) | Median (s) | vs. baseline |
| :--- | :--- | ---: | :--- |
| `format \| CSV` | 6.02 / 3.96 / 3.70 | 3.96 | Baseline |
| `format \| Parquet` | 2.44 / 1.22 / 1.25 | **1.25** | **3.17x faster** (-68%) |
| `shuffle.partitions=200` | 3.75 / 2.13 / 2.04 | 2.13 | Baseline (Spark default) |
| `shuffle.partitions=32` | 1.27 / 1.18 / 1.19 | 1.19 | 1.79x faster (-44%) |
| `shuffle.partitions=8` | 1.24 / 1.10 / 1.17 | **1.17** | **1.82x faster** (-45%) |
| `join \| sort-merge` | 5.05 / 1.84 / 1.85 | 1.85 | Baseline |
| `join \| broadcast` | 1.93 / 1.11 / 1.11 | **1.11** | **1.67x faster** (-40%) |
| `3 queries \| no cache` | 3.71 / 2.70 / 2.90 | 2.90 | Baseline |
| `3 queries \| cache()` | 3.79 / 2.09 / 2.03 | **2.09** | 1.39x faster (-28%) |
| `groupBy UF,LOC \| AQE off` | 2.81 / 1.74 / 1.74 | 1.74 | Baseline (200 partitions) |
| `groupBy UF,LOC \| AQE on` | 1.71 / 1.56 / 1.52 | 1.56 | 1.12x faster (-10%) |

The first run of almost every series is the slowest (JVM warm-up, cold file cache), which is why the median is reported.

### Join plans (`explain()`)
- **Sort-merge:** both sides go through an `Exchange hashpartitioning` and a `Sort` before the `SortMergeJoin`, so the 3.2M-row table is shuffled and sorted.
- **Broadcast:** the plan shows `BroadcastHashJoin` with a `BroadcastExchange` on the 27-row table; the large table is not shuffled or sorted for the join (only the final aggregation still has an `Exchange`).

### Investigation: an unexpectedly slow join
In the first version of this benchmark both joins took **9-11 s**, versus ~1.2 s for an aggregation over the same data, and broadcast seemed to help by only ~14%. The plans were correct (`SortMergeJoin` vs `BroadcastHashJoin`), but the small table appeared as `Scan ExistingRDD` because it was built with `spark.createDataFrame` from a Python list. `join_test.py` isolates this by building the same 27-row table two ways:

| Case | Runs (s) | Median (s) |
| :--- | :--- | ---: |
| No join (reference `groupBy`) | 3.94 / 1.22 / 1.14 | 1.22 |
| Python list, sort-merge | 11.27 / 10.35 / 10.13 | 10.35 |
| Python list, broadcast | 9.68 / 9.82 / 9.89 | 9.82 |
| SQL `VALUES`, sort-merge | 2.46 / 2.31 / 2.30 | 2.31 |
| SQL `VALUES`, broadcast | 1.83 / 1.38 / 1.38 | 1.38 |

Creating the table with SQL `VALUES` (a `LocalTableScan`, evaluated entirely in the JVM) removed ~8.5 s of fixed overhead per query. This is consistent with Python worker startup overhead on Windows, though I did not measure that directly. The benchmark now builds the table with SQL `VALUES`, and the join results above come from that version.

---

## What I Learned

- **File format had the biggest impact (3.17x):** Parquet is columnar and compressed, so Spark reads only the 8 columns it needs. CSV still has to read and parse the whole ~2 GB text file. The gap held in every run, including the warm ones.
- **The default 200 shuffle partitions is too many for local mode:** going to 32 or 8 cut runtime by ~45%, because 200 tiny tasks add scheduling overhead for little data. 32 and 8 performed the same, so the gain comes from leaving the 200-partition default, not from fine tuning. Experiment 5 shows that **AQE recovers part of this on its own** by coalescing small post-shuffle partitions at runtime (-10%), which is why experiments 1-4 run with AQE off.
- **`cache()` pays off when a cleaned DataFrame is reused (1.39x):** the first query pays to fill the cache, and the next ones skip the Parquet scan and cleaning steps.
- **Broadcast join removed the shuffle and sort of the large table (1.67x):** the plans show it, and the broadcast join ran almost as fast as an aggregation with no join.
- **How a small DataFrame is created can dominate a query:** in PySpark, building a small table from a Python list (`createDataFrame`) added ~8.5 s per query on my Windows setup, hiding the benefit of the broadcast join. Creating it with SQL `VALUES` (`LocalTableScan`) removed it. `explain()` showed the difference (`ExistingRDD` vs `LocalTableScan`).
- **Windows local Spark gotchas:** it needs Java 17, `winutils.exe` and `hadoop.dll` in `HADOOP_HOME\bin`, and `PYSPARK_PYTHON` set to the virtual environment's Python.
- ## Spark UI observations
Screenshots from the Spark UI (`localhost:4040`) at the end of a full run. (The Storage tab is empty because the benchmark releases cached data after each run.)

### Same shuffle data: 200 tasks vs. 1 task (Stages tab)
![Stages tab](pictures/Stage_for_all_jobs.png)

The last six shuffle stages belong to experiment 5 (AQE off x3, then AQE on x3). All of them read the same ~109.7 KiB of shuffle data. With AQE off, the stage is split into `200/200` tasks (~0.2 s); with AQE on, it runs as a single `1/1` task (10-34 ms). This is consistent with AQE coalescing 200 tiny post-shuffle partitions into one, and with why the default 200 partitions is too many for this data size.

### Two jobs per AQE query (SQL / DataFrame tab)
![SQL tab](pictures/SQL_DataFrame.png)

Queries 48-50 (AQE off) ran as one job each, while queries 51-53 (AQE on) ran as two jobs each (e.g. 57+58): with AQE, Spark first materializes the shuffle stage and then re-plans the rest of the query with real statistics. The run completed 54 queries with no failures.

### Executor health (Executors tab)
![Executors tab](pictures/Executors.png)

A single local executor with 12 cores ran 6,129 tasks with no failures and read ~7 GiB of input. GC time was ~2 s out of ~5.0 min of cumulative task time, so memory pressure was not a bottleneck with 6 GB of driver memory.

## Limitations
- Single machine, local mode, 3 repetitions per setting, no randomized order. The AQE difference (~10%) is within the run-to-run spread and should be read as an indication, not a conclusion; the larger effects (format, partitions, broadcast join, cache) were consistent across warm runs.
- Results on a real cluster (network shuffle, many executors) would differ, especially for partitions and broadcast.

## AI Usage
This project was built with AI-assisted tooling: LLM assistants helped write and review the scripts, and helped investigate the join overhead described above. All benchmarks were run on my own machine, and every number in this README comes from those runs (`results.csv`, `business_results.csv`, `run_metadata.json`).
