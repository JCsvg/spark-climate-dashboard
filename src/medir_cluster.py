"""Roda a consulta da pergunta 6 no cluster e resume o log de eventos do Spark.

Chamado por src/medir_cluster.sh, um processo por quantidade de workers.
A última linha impressa é um JSON com os tempos de cada tarefa.
"""
import json
import math
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, substring, sum

WORKERS = int(sys.argv[1])
DATA = "/app/src/data"
TEMPERATURAS = f"{DATA}/GlobalLandTemperaturesByCity.csv"
PARTICOES = 32
LOGS = Path("/tmp/eventos")
LOGS.mkdir(exist_ok=True)

spark = (
    SparkSession.builder.appName("clima_co2_q6")
    .master("spark://jc-medir-master:7077")
    .config("spark.cores.max", WORKERS)
    .config("spark.executor.cores", 1)
    .config("spark.executor.memory", "1g")
    .config("spark.scheduler.minRegisteredResourcesRatio", "1.0")
    .config("spark.scheduler.maxRegisteredResourcesWaitingTime", "60s")
    # 32 partições em cada etapa, sem ajuste adaptativo nem broadcast
    .config("spark.sql.files.maxPartitionBytes", math.ceil(os.path.getsize(TEMPERATURAS) / PARTICOES))
    .config("spark.sql.shuffle.partitions", PARTICOES)
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.autoBroadcastJoinThreshold", -1)
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", f"file://{LOGS}")
    .config("spark.eventLog.rolling.enabled", "false")
    .config("spark.eventLog.compress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

temperaturas = spark.read.csv(
    TEMPERATURAS,
    header=True,
    schema="dt string, AverageTemperature double, Uncertainty double, "
    "City string, Country string, Latitude string, Longitude string",
).withColumn("Year", substring("dt", 1, 4).cast("int"))
bruto = spark.read.csv(f"{DATA}/owid-co2-data.csv", header=True)
co2 = bruto.select(
    col("country").alias("Country"),
    col("year").cast("int").alias("Year"),
    col("iso_code"),
    col("co2").cast("double").alias("co2"),
)

spark.sparkContext.setJobGroup("q6", "pergunta 6")
temp = temperaturas.filter(col("Year").between(1970, 2012) & col("AverageTemperature").isNotNull())
temp = temp.groupBy("Country", "Year").agg(avg("AverageTemperature").alias("AvgTemp"))
co2 = co2.filter(col("iso_code").isNotNull() & col("co2").isNotNull())
juntos = temp.join(co2, ["Country", "Year"], "inner")
linhas = sorted(juntos.groupBy("Year").agg(avg("AvgTemp"), sum("co2")).collect())
spark.sparkContext.setJobGroup("contagem", "linhas das entradas")
totais = [temperaturas.count(), bruto.count()]
spark.stop()

eventos = [json.loads(linha) for log in LOGS.iterdir() for linha in log.open()]
jobs = [
    e
    for e in eventos
    if e["Event"] == "SparkListenerJobStart" and e["Properties"].get("spark.jobGroup.id") == "q6"
]
etapas = {s for job in jobs for s in job["Stage IDs"]}
tarefas = [e for e in eventos if e["Event"] == "SparkListenerTaskEnd" and e["Stage ID"] in etapas]
executores = sorted({t["Task Info"]["Executor ID"] for t in tarefas}, key=int)
inicio = min(job["Submission Time"] for job in jobs)
fim = max(
    e["Completion Time"]
    for e in eventos
    if e["Event"] == "SparkListenerJobEnd" and e["Job ID"] in {j["Job ID"] for j in jobs}
)
por_etapa = {}
for t in tarefas:
    info = t["Task Info"]
    por_etapa.setdefault(t["Stage ID"], []).append(
        [
            executores.index(info["Executor ID"]),
            info["Index"],
            info["Launch Time"] - inicio,
            info["Finish Time"] - inicio,
        ]
    )

# a etapa de 1 tarefa lê o CSV de CO₂; as três de 32 são, na ordem, leitura, junção e soma
grandes = [sorted(v, key=lambda x: x[1]) for _, v in sorted(por_etapa.items()) if len(v) == PARTICOES]
pequenas = [v for v in por_etapa.values() if len(v) != PARTICOES]
if len(grandes) != 3 or len(executores) != WORKERS:
    sys.exit(f"plano inesperado: {[len(v) for v in por_etapa.values()]}, executores {executores}")
print(
    json.dumps(
        {
            "total": fim - inicio,
            "etapas": grandes,
            "co2": [t for v in pequenas for t in v],
            "entradas": totais,
            "resultado": [[a, round(t, 2), round(c / 1000, 1)] for a, t, c in linhas],
        }
    )
)
