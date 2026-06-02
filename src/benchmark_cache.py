import time
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import seaborn as sns

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, round as spark_round, floor, stddev, desc, year, month, to_date, regexp_replace, rank, lag, abs as spark_abs
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression

# ── Sessão Spark ─────────────────────────────────────────────────────────────

spark = (
    SparkSession.builder
    .appName("Benchmark_Cache")
    .master("local[2]")
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    .config("spark.driver.memory", "3g")
    .getOrCreate()
)

# ── ETL base (mesmo do notebook) ─────────────────────────────────────────────

def build_df_clean():
    df_temp = spark.read.csv(
        "/app/src/data/GlobalLandTemperaturesByCity.csv",
        header=True, inferSchema=True
    )
    df = df_temp.dropna(subset=["AverageTemperature"])
    df = (
        df
        .withColumn("dt",        to_date(col("dt"), "yyyy-MM-dd"))
        .withColumn("Year",      year(col("dt")))
        .withColumn("Month",     month(col("dt")))
        .withColumn("Latitude",  regexp_replace(col("Latitude"),  "[A-Za-z]", "").cast("float"))
        .withColumn("Longitude", regexp_replace(col("Longitude"), "[A-Za-z]", "").cast("float"))
    )
    return df

# ── Queries (as mesmas do notebook) ──────────────────────────────────────────

def run_q1(df):
    return (
        df.filter(col("Year") >= 1900)
        .withColumn("Decade", floor(col("Year") / 10) * 10)
        .groupBy("Decade")
        .agg(spark_round(avg("AverageTemperature"), 2).alias("Media_Global_Temp"))
        .orderBy("Decade")
        .count()  # .count() força a materialização completa do resultado
    )

def run_q2(df):
    mapa = spark.createDataFrame([
        ("Brazil", "South America"), ("United States", "North America"),
        ("France", "Europe"), ("China", "Asia"),
        ("South Africa", "Africa"), ("Australia", "Oceania"),
    ], ["Country", "Continent"])
    agg = (
        df.filter(col("Year") >= 1974).join(mapa, "Country")
        .groupBy("Continent", "Year")
        .agg(spark_round(avg("AverageTemperature"), 2).alias("Temp"))
    )
    win = Window.partitionBy("Continent").orderBy(desc("Temp"))
    return agg.withColumn("Rank", rank().over(win)).filter(col("Rank") <= 10).count()

def run_q3(df):
    return (
        df.filter(col("Year") >= 1924)
        .groupBy("City", "Country")
        .agg(spark_round(stddev("AverageTemperature"), 4).alias("Instabilidade_Temp"))
        .orderBy(desc("Instabilidade_Temp"))
        .count()
    )

def run_q4(df):
    df_t = (
        df.filter((col("Latitude") >= -23.5) & (col("Latitude") <= 23.5))
        .withColumn("MaxTemp", col("AverageTemperature") + col("AverageTemperatureUncertainty"))
        .withColumn("MinTemp", col("AverageTemperature") - col("AverageTemperatureUncertainty"))
    )
    df_t.stat.corr("MaxTemp", "MinTemp")
    return df_t.count()

def run_q5(df):
    win = Window.partitionBy("City")
    return (
        df.withColumn("Media_Historica", avg("AverageTemperature").over(win))
        .filter(col("AverageTemperatureUncertainty") > (0.10 * spark_abs(col("Media_Historica"))))
        .count()
    )

def run_q6(df):
    df_co2 = spark.read.csv("/app/src/data/owid-co2-data.csv", header=True, inferSchema=True)
    agregados = ["World", "Asia", "Europe", "Africa", "North America",
                 "South America", "Oceania", "European Union (27)"]
    df_co2_clean = (
        df_co2.filter(~col("country").isin(agregados))
        .select(col("country").alias("Country"), col("year").alias("Year"), col("co2"))
    )
    df_temp_country = (
        df.filter(col("Year") >= 1970)
        .groupBy("Country", "Year")
        .agg(avg("AverageTemperature").alias("AvgTemp"))
    )
    return df_temp_country.join(df_co2_clean, ["Country", "Year"], "inner").count()

def run_q7(df):
    df_p7 = df.filter(col("Year") >= 2000).withColumn("Decade", floor(col("Year") / 10) * 10)
    agg   = df_p7.groupBy("Country", "Decade").agg(avg("AverageTemperature").alias("Temp"))
    win   = Window.partitionBy("Country").orderBy("Decade")
    return (
        agg.withColumn("Temp_Anterior", lag("Temp", 1).over(win))
        .na.drop()
        .withColumn("Aceleracao", spark_round(col("Temp") - col("Temp_Anterior"), 4))
        .orderBy(desc("Aceleracao"))
        .count()
    )

def run_q8(df):
    df_ml = (
        df.filter((col("City") == "São Paulo") & (col("Year") >= 2000))
        .groupBy("Year")
        .agg(avg("AverageTemperature").alias("Temp"))
    )
    assembler = VectorAssembler(inputCols=["Year"], outputCol="features")
    df_vec    = assembler.transform(df_ml).select("features", col("Temp").alias("label"))
    model     = LinearRegression(featuresCol="features", labelCol="label").fit(df_vec)
    previsao  = spark.createDataFrame([(2024,),(2025,),(2026,),(2027,),(2028,)], ["Year"])
    return model.transform(assembler.transform(previsao)).count()

QUERIES = [
    ("Q1 — Média por Década",       run_q1),
    ("Q2 — Top 10 por Continente",  run_q2),
    ("Q3 — Instabilidade Térmica",  run_q3),
    ("Q4 — Correlação Trópicos",    run_q4),
    ("Q5 — Qualidade dos Dados",    run_q5),
    ("Q6 — CO2 vs Temperatura",     run_q6),
    ("Q7 — Aceleração Térmica",     run_q7),
    ("Q8 — Previsão São Paulo",     run_q8),
]

N_RUNS = 5   # número de repetições por query

# ── Benchmark SEM cache ───────────────────────────────────────────────────────

LOG = open("/app/src/docs/benchmark_log.txt", "w", buffering=1)

def log(msg):
    print(msg)
    LOG.write(msg + "\n")

log(f"\n=== RODANDO SEM CACHE ({N_RUNS} vezes cada) ===")
# DataFrame sem cache: construído UMA vez. Spark relê o CSV a cada ação (lazy),
# mas não acumulamos 40 objetos DataFrame em memória simultaneamente.
df_sem = build_df_clean()
tempos_sem = []
for nome, fn in QUERIES:
    runs = []
    for i in range(N_RUNS):
        t0 = time.time()
        fn(df_sem)
        runs.append(round(time.time() - t0, 2))
        log(f"  {nome} [{i+1}/{N_RUNS}]: {runs[-1]}s")
    media = round(sum(runs) / N_RUNS, 2)
    tempos_sem.append(media)
    log(f"  → média: {media}s\n")

# ── Benchmark COM cache ───────────────────────────────────────────────────────

log(f"\n=== RODANDO COM CACHE ({N_RUNS} vezes cada) ===")

# Materializa o cache uma única vez antes de todas as rodadas
df_cached = build_df_clean()
df_cached.cache()
df_cached.count()

tempos_com = []
for nome, fn in QUERIES:
    runs = []
    for i in range(N_RUNS):
        t0 = time.time()
        fn(df_cached)               # cache já está quente — apenas executa a query
        runs.append(round(time.time() - t0, 2))
        log(f"  {nome} [{i+1}/{N_RUNS}]: {runs[-1]}s")
    media = round(sum(runs) / N_RUNS, 2)
    tempos_com.append(media)
    log(f"  → média: {media}s\n")

df_cached.unpersist()

# ── Tabela de resultados ──────────────────────────────────────────────────────

labels = [q[0] for q in QUERIES]
df_result = pd.DataFrame({
    "Query":    labels,
    "Sem Cache (s)": tempos_sem,
    "Com Cache (s)": tempos_com,
})
df_result["Diferença (s)"] = (df_result["Sem Cache (s)"] - df_result["Com Cache (s)"]).round(2)
df_result["Speedup"] = (df_result["Sem Cache (s)"] / df_result["Com Cache (s)"]).round(2)

log("\n=== TABELA COMPARATIVA ===")
log(df_result.to_string(index=False))
df_result.to_csv("/app/src/docs/benchmark_cache.csv", index=False)

# ── Gráficos separados ────────────────────────────────────────────────────────

sns.set_theme(style="whitegrid")
rotulos  = [l.split("—")[0].strip() for l in labels]
x        = list(range(len(labels)))
speedups = df_result["Speedup"].tolist()


# ── Gráfico 1: Sem cache vs Com cache lado a lado ─────────────────────────────

largura  = 0.38
pos_sem  = [i - largura / 2 for i in x]
pos_com  = [i + largura / 2 for i in x]
max_t    = max(tempos_sem) * 1.18

fig1, ax = plt.subplots(figsize=(16, 7))

b_sem = ax.bar(pos_sem, tempos_sem, width=largura, color="#E05C5C",
               edgecolor="white", label="Sem Cache")
b_com = ax.bar(pos_com, tempos_com, width=largura, color="#5C9BE0",
               edgecolor="white", label="Com Cache")

for bar in b_sem:
    ax.text(bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max_t * 0.008,
            f"{bar.get_height():.1f}s",
            ha="center", va="bottom", fontsize=9, fontweight="bold", color="#C0392B")

for bar in b_com:
    ax.text(bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max_t * 0.008,
            f"{bar.get_height():.1f}s",
            ha="center", va="bottom", fontsize=9, fontweight="bold", color="#1A5276")

ax.set_xticks(x)
ax.set_xticklabels(rotulos, fontsize=11)
ax.set_ylabel("Tempo (segundos)", fontsize=11)
ax.set_title("Tempo de execução: Sem Cache vs Com Cache  —  Q1 a Q8",
             fontweight="bold", fontsize=13)
ax.set_ylim(0, max_t)
ax.legend(fontsize=11)
plt.tight_layout()
fig1.savefig("/app/src/docs/bench_tempo_execucao.png", dpi=150, bbox_inches="tight")
plt.close(fig1)


# ── Gráfico 2: Speedup ────────────────────────────────────────────────────────

cores = ["#2ECC71" if s >= 5 else "#F39C12" if s >= 2 else "#E74C3C" for s in speedups]

fig2, ax = plt.subplots(figsize=(14, 6))
barras = ax.bar(x, speedups, color=cores, edgecolor="white", width=0.6)
ax.axhline(y=1, color="gray", linestyle="--", linewidth=1.2)

for bar, sp in zip(barras, speedups):
    ax.text(bar.get_x() + bar.get_width() / 2,
            bar.get_height() + max(speedups) * 0.015,
            f"{sp:.1f}×",
            ha="center", va="bottom", fontsize=10, fontweight="bold")

ax.set_xticks(x)
ax.set_xticklabels(rotulos, fontsize=11)
ax.set_ylabel("Speedup  (Sem Cache ÷ Com Cache)", fontsize=11)
ax.set_title("Speedup do cache por query  —  Q1 a Q8", fontweight="bold", fontsize=13)
ax.set_ylim(0, max(speedups) * 1.18)

legenda = [
    mpatches.Patch(color="#2ECC71", label="Speedup ≥ 5×"),
    mpatches.Patch(color="#F39C12", label="2× ≤ Speedup < 5×"),
    mpatches.Patch(color="#E74C3C", label="Speedup < 2×"),
    plt.Line2D([0], [0], color="gray", linestyle="--", label="1× (sem melhoria)"),
]
ax.legend(handles=legenda, fontsize=9)
plt.tight_layout()
fig2.savefig("/app/src/docs/bench_speedup.png", dpi=150, bbox_inches="tight")
plt.close(fig2)


log("\nArquivos salvos em /app/src/docs/:")
log("  bench_tempo_execucao.png")
log("  bench_speedup.png")
log("  benchmark_cache.csv")
spark.stop()
