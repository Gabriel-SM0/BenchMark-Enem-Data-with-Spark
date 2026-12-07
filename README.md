# ENEM Microdata with Apache Spark: Analysis & Performance Tuning

> **Business question:** How do ENEM 2025 scores vary by school administrative type, school location (urban/rural), and state?  
> **Engineering question:** Which Spark choices (file format, shuffle partitions, join strategy, caching, AQE) impact runtime the most?

---

## Setup

1. Download the open dataset **Microdados do ENEM** from [INEP](https://www.gov.br/inep/pt-br/acesso-a-informacao/dados-abertos/microdados/enem).
2. Extract the CSV from `DADOS/` (the data dictionary is located in `DICIONARIO/`).
3. Install PySpark (requires **Java 11 or 17**) and run the benchmark:
4. On my case, I have two java versions, so need to run using .\run.ps1 "caminho\para\MICRODADOS_ENEM_20XX.csv" using a java 17 to avoid uninstall my java 26.

```bash
pip install pyspark
python benchmark_enem.py microdados_enem_2025/DADOS/RESULTADOS_2025.csv
```

---

## Experiments

All benchmarks use the `noop` sink, run **3 repetitions**, and report the **median** runtime.

| # | Experiment | What is tested |
| :-: | :--- | :--- |
| 1 | **CSV vs. Parquet** | Same aggregation query on both formats (+ one-off CSV → Parquet conversion cost) |
| 2 | **Shuffle Partitions** | `spark.sql.shuffle.partitions` set to `200`, `32`, and `8` on a multi-key `groupBy` |
| 3 | **Join Strategy** | Sort-merge vs. broadcast join with a small `UF -> region` table, comparing `explain()` plans |
| 4 | **Caching** | `cache()` vs. recompute across three sequential queries |
| 5 | **Adaptive Query Execution (AQE)** | AQE `on` vs. `off` on a skewed grouping (some states concentrate far more candidates) |

---

## Findings (Business)

Analysis across **`3,244,348`** candidates with all 5 ENEM 2025 scores (`business_results.csv`):

### Average Score by School Administrative Type (`TP_DEPENDENCIA_ADM_ESC`)

| School Type | Candidates | Avg. Score |
| :--- | ---: | ---: |
| 4 — Private (`Privada`) | 252,092 | **610.5** |
| 1 — Federal | 68,463 | **583.5** |
| 3 — Municipal | 6,602 | 540.0 |
| Not informed _(mostly prior graduates)_ | 1,955,863 | 536.7 |
| 2 — State (`Estadual`) | 961,328 | 497.1 |

- **Private schools** lead with `610.5` (+113.4 points above State schools), followed closely by **Federal public schools** (`583.5`, +86.4 points above State schools).

### Average Score by School Location (`TP_LOCALIZACAO_ESC`)

| Location | Candidates | Avg. Score |
| :--- | ---: | ---: |
| 1 — Urban (`Urbana`) | 1,225,900 | **526.2** |
| 2 — Rural | 62,585 | 483.3 |
| Not informed | 1,955,863 | 536.7 |

- **Urban schools** score **42.9 points** higher on average than **Rural schools** (`526.2` vs. `483.3`).

### Top 10 States by Average Score (`SG_UF_PROVA`)

| Rank | State (UF) | Candidates | Avg. Score |
| :-: | :--- | ---: | ---: |
| 1 | SP | 511,757 | **557.9** |
| 2 | DF | 56,633 | 556.8 |
| 3 | SC | 72,924 | 555.8 |
| 4 | MG | 307,991 | 553.6 |
| 5 | RS | 121,437 | 552.7 |
| 6 | ES | 56,380 | 548.9 |
| 7 | RJ | 221,151 | 547.7 |
| 8 | PR | 132,004 | 544.9 |
| 9 | GO | 109,987 | 539.1 |
| 10 | RN | 81,832 | 533.1 |

- Regional inequality is pronounced: states in the **Southeast, South, and DF** lead (`SP: 557.9`, `DF: 556.8`, `SC: 555.8`), while the lowest averages occur in the **North/Northeast** (`MA: 495.6`, `PA: 493.8`, `AM: 489.1`) — a **68.8-point gap** between highest and lowest state averages.

---

## Results (Engineering)

**Environment (`run_metadata.json`):**  
CPU: `13th Gen Intel Core i5-1334U (12 logical cores)` | RAM: `15.63 GB` | Spark: `4.3.0` (`local[*]`, 6 GB driver memory) | Java: `17.0.21.1` | Python: `3.11.9` | Rows after cleaning: `3,244,348` | Total runtime: `151.41s`

| Experiment | Median Time (s) | Relative Gain |
| :--- | ---: | :--- |
| `format \| CSV` | 4.41 | Baseline |
| `format \| Parquet` | **1.35** | **3.27× faster** (−69%) |
| `groupBy \| shuffle.partitions=200` | 2.32 | Baseline (Spark default) |
| `groupBy \| shuffle.partitions=32` | 1.35 | 1.72× faster (−42%) |
| `groupBy \| shuffle.partitions=8` | **1.21** | **1.92× faster** (−48%) |
| `join \| sort-merge` | 10.73 | Baseline |
| `join \| broadcast` | **9.21** | **1.17× faster** (−14%) |
| `3 queries \| no cache` | 2.97 | Baseline |
| `3 queries \| cache()` | **2.20** | **1.35× faster** (−26%) |
| `groupBy UF,LOC \| AQE off` | 1.86 | Baseline (`shuffle.partitions=200`) |
| `groupBy UF,LOC \| AQE on` | **1.61** | **1.16× faster** (−13%) |

---

## What I Learned

- **File format had the biggest impact (3.27× speedup):** Moving from row-based CSV (`4.41s`) to columnar, compressed Parquet (`1.35s`) lets Spark read only the 8 needed columns instead of parsing all ~70 columns of the 2 GB file.
- **Default `shuffle.partitions=200` is too high for local mode:** Reducing shuffle partitions from `200` (`2.32s`) to `8` (`1.21s`) cut runtime nearly in half by eliminating scheduling overhead from tiny partitions.
- **Caching pays off when reusing a cleaned DataFrame (1.35× speedup):** `.cache()` reduced 3 sequential queries from `2.97s` to `2.20s` by avoiding repeated Parquet scans and cleaning steps.
- **Broadcast joins avoid shuffling the large table:** Broadcasting the 27-row `UF -> region` table reduced join runtime from `10.73s` to `9.21s` by eliminating shuffle and sort on the 3.24M-row ENEM dataset.
- **AQE helps automatically when partition count is suboptimal:** With `shuffle.partitions=200`, turning AQE on improved runtime from `1.86s` to `1.61s` by coalescing small post-shuffle partitions at runtime.
- **Windows local Spark gotchas:** Running PySpark locally on Windows requires a compatible JDK (Java 17), Hadoop native binaries (`winutils.exe` and `hadoop.dll` in `HADOOP_HOME\bin`), and setting `PYSPARK_PYTHON` to the virtual environment's executable.
