# Análise Global de Mudanças Climáticas com Apache Spark

> Projeto acadêmico de análise de dados climáticos em larga escala usando Apache Spark em cluster Docker. Responde 8 perguntas analíticas sobre temperatura global e emissões de CO2, produzindo CSVs e gráficos em PDF como saída.

---

## Sumário

1. [[#Visão Geral do Projeto]]
2. [[#Estrutura de Pastas]]
3. [[#Os Dados — Fontes e Campos]]
4. [[#Infraestrutura Docker]]
   - [[#Dockerfile]]
   - [[#docker-compose.yml]]
   - [[#requirements.txt]]
5. [[#O Notebook — Célula por Célula]]
   - [[#Célula 1 — Sessão Spark e Ingestão]]
   - [[#Célula 2 — ETL e Funções Auxiliares]]
   - [[#Q1 — Média por Década]]
   - [[#Q2 — Anomalias por Continente]]
   - [[#Q3 — Cidades em Risco]]
   - [[#Q4 — Correlação nos Trópicos]]
   - [[#Q5 — Qualidade dos Dados]]
   - [[#Q6 — CO2 vs Temperatura]]
   - [[#Q7 — Aceleração Térmica por País]]
   - [[#Q8 — Previsão com Machine Learning]]
6. [[#Script Auxiliar — gerar_grafico.py]]
7. [[#Saídas Geradas]]
8. [[#Como Rodar o Projeto]]
9. [[#Fluxo Completo — Do Dado Bruto ao Resultado]]

---

## Visão Geral do Projeto

O projeto usa **Apache Spark** — um framework de processamento de dados distribuído — para analisar dois datasets climáticos históricos:

- **Temperaturas globais por cidade** (Berkeley Earth / Kaggle) — cobrindo séculos de medições
- **Emissões de CO2 por país** (Our World in Data) — série histórica de carbono

A ideia central é rodar o Spark não em uma máquina local comum, mas em um **cluster real dentro de containers Docker**: um nó `master` que coordena o trabalho e dois `workers` que executam as tarefas em paralelo. O Jupyter Lab roda dentro do `master`, permitindo desenvolver e executar o notebook interativamente.

O pipeline segue o padrão clássico de dados: **Ingestão → Limpeza (ETL) → Análise → Visualização**.

---

## Estrutura de Pastas

```
spark-analise-climatica/
├── docker/
│   ├── Dockerfile           ← define a imagem base do cluster
│   ├── docker-compose.yml   ← orquestra master + 2 workers
│   └── requirements.txt     ← todas as dependências Python fixadas
└── src/
    ├── data/                ← datasets brutos (não versionados no git)
    │   ├── GlobalLandTemperaturesByCity.csv
    │   └── owid-co2-data.csv
    ├── docs/                ← CSVs gerados pelas 8 análises
    ├── pdf/                 ← gráficos em PDF de cada análise
    ├── dicionario_dados.md  ← descrição formal dos campos do join final
    ├── gerar_grafico.py     ← script auxiliar para dashboard local
    └── analise_climatica.ipynb  ← notebook principal
```

Os datasets não estão no git porque são arquivos grandes. Devem ser baixados manualmente e colocados em `src/data/` antes de subir o cluster.

---

## Os Dados — Fontes e Campos

### Dataset 1: `GlobalLandTemperaturesByCity.csv`

Fonte: Berkeley Earth (Kaggle). Cada linha representa a temperatura média de uma cidade em um mês específico ao longo da história.

| Campo | Descrição |
|---|---|
| `dt` | Data no formato `YYYY-MM-DD` (sempre dia 01, representa o mês) |
| `AverageTemperature` | Temperatura média do mês em graus Celsius |
| `AverageTemperatureUncertainty` | Margem de erro da medição (±°C) |
| `City` | Nome da cidade |
| `Country` | País da cidade |
| `Latitude` | Latitude geográfica (ex: `51.45N`, `23.72S`) |
| `Longitude` | Longitude geográfica (ex: `9.95E`, `46.64W`) |

As coordenadas vêm com letras cardinais (`N`, `S`, `E`, `W`) — isso é relevante porque o ETL precisa remover essas letras para converter para número.

### Dataset 2: `owid-co2-data.csv`

Fonte: Our World in Data. Contém dezenas de métricas sobre emissões de carbono por país e ano. O projeto usa apenas 3 colunas:

| Campo | Descrição |
|---|---|
| `country` | Nome do país (ou região agregada como "World") |
| `year` | Ano da medição |
| `co2` | Emissões totais de CO2 em milhões de toneladas |

---

## Infraestrutura Docker

### Dockerfile

```dockerfile
FROM python:3.12-slim-bookworm
```

A imagem parte de uma Python 3.12 enxuta (versão Debian "slim"). Não usa uma imagem oficial do Spark porque o PySpark é instalado via pip como qualquer outra biblioteca Python — mais simples de manter.

```dockerfile
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*
```

Instala o **Java 17** — obrigatório porque o núcleo do Spark (escrito em Scala/JVM) precisa do Java para rodar. O `procps` é utilitário do sistema. O `rm -rf /var/lib/apt/lists/*` limpa o cache do apt para manter a imagem menor.

```dockerfile
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin
```

Define variáveis de ambiente para que qualquer processo dentro do container saiba onde está o Java. Sem isso, o Spark não encontra a JVM.

```dockerfile
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
```

Define `/app` como diretório de trabalho, copia o arquivo de dependências e instala tudo. O `--no-cache-dir` evita que o pip guarde cache no container, mantendo a imagem menor.

```dockerfile
ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
ENV PATH=$PATH:$SPARK_HOME/sbin:$SPARK_HOME/bin
```

Aponta onde o PySpark foi instalado — este caminho é onde o pip coloca os scripts de cluster do Spark (`spark-class`, `start-master.sh`, etc.), necessários para o `docker-compose.yml` iniciar os nós.

---

### docker-compose.yml

O Compose cria **3 containers** a partir da mesma imagem, cada um com um papel diferente:

#### `spark-master`

```yaml
command: >
  bash -c "$$SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master --host 0.0.0.0
           & jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root
             --ServerApp.token='1234' --ServerApp.password=''"
```

Roda **dois processos em paralelo** (`&` no shell):
1. O **Spark Master** — o coordenador do cluster, que recebe jobs e distribui tarefas
2. O **Jupyter Lab** — interface web para executar o notebook, com token `1234`

O `--host 0.0.0.0` faz os dois serviços ouvirem em todas as interfaces de rede, o que é necessário para acessá-los de fora do container.

```yaml
ports:
  - "8890:8888"  # Jupyter Lab → http://localhost:8890
  - "8085:8080"  # Spark Master UI → http://localhost:8085
  - "7077:7077"  # porta interna de comunicação do cluster
  - "4040:4040"  # Spark App UI (ativa durante uma aplicação)
```

Mapeia portas do container para a máquina local. A porta `7077` é a que os workers usam para se conectar ao master — por isso fica exposta entre containers.

```yaml
volumes:
  - ../src:/app/src
```

Monta a pasta `src/` local dentro do container como `/app/src`. Isso significa que os arquivos CSV que você coloca em `src/data/` ficam visíveis dentro do container, e os CSVs/PDFs gerados pelo notebook aparecem diretamente na sua máquina.

#### `spark-worker` e `spark-worker-2`

```yaml
command: bash -c "$$SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077"
```

Cada worker inicia e se conecta ao master pelo endereço `spark://spark-master:7077` — o Docker Compose resolve `spark-master` como o hostname do container master automaticamente.

```yaml
environment:
  - SPARK_WORKER_CORES=2
  - SPARK_WORKER_MEMORY=2g
```

Define os recursos que cada worker oferece ao cluster: 2 núcleos de CPU e 2 GB de RAM. Ajuste esses valores conforme o hardware disponível. Com 2 workers, o cluster tem no total 4 cores e 4 GB disponíveis para processamento paralelo.

```yaml
depends_on:
  - spark-master
```

Garante que o master sobe antes dos workers. Sem isso, os workers tentariam se conectar a um master que ainda não existe.

---

### requirements.txt

Lista todas as dependências Python com versões fixadas (pinned). As principais para o projeto:

| Biblioteca | Para que serve |
|---|---|
| `pyspark==4.1.1` | O próprio Apache Spark para Python |
| `jupyterlab==4.5.7` | Interface web para o notebook |
| `pandas==2.3.3` | Conversão Spark → Pandas para salvar CSVs |
| `matplotlib==3.10.9` | Geração dos gráficos |
| `seaborn==0.13.2` | Estilização dos gráficos |
| `numpy==2.2.6` | Operações numéricas auxiliares |
| `py4j==0.10.9.9` | Ponte de comunicação Python ↔ JVM (Spark) |

As versões são fixadas para garantir reprodutibilidade — o projeto sempre roda com exatamente as mesmas versões, independente de quando for executado.

---

## O Notebook — Célula por Célula

O notebook `analise_climatica.ipynb` é o coração do projeto. Ele está organizado em seções: setup, ETL e as 8 perguntas analíticas.

---

### Célula 1 — Sessão Spark e Ingestão

```python
try:
    spark.stop()
except Exception:
    pass
```

Antes de tudo, tenta encerrar qualquer sessão Spark anterior. Isso é importante em notebooks porque, se você reexecutar a célula, uma sessão ativa pode causar conflitos. O `try/except` silencia o erro caso não haja sessão anterior.

```python
spark = (
    SparkSession.builder
    .appName("Projeto_Spark_Clima_CO2")
    .master("spark://spark-master:7077")
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    .config("spark.memory.offHeap.enabled", "true")
    .config("spark.memory.offHeap.size", "2g")
    .getOrCreate()
)
```

Cria a **SparkSession** — o ponto de entrada para qualquer operação Spark. Parâmetro a parâmetro:

- `.appName(...)` — nome que aparece na UI do Spark
- `.master("spark://spark-master:7077")` — conecta ao cluster Docker (não roda localmente)
- `spark.sql.legacy.timeParserPolicy = LEGACY` — necessário para o Spark 3+ conseguir parsear datas no formato antigo `yyyy-MM-dd` presente no dataset
- `spark.memory.offHeap` — habilita uso de memória fora do heap da JVM, aliviando pressão no garbage collector para datasets grandes

```python
df_temp = spark.read.csv("/app/src/data/GlobalLandTemperaturesByCity.csv",
                         header=True, inferSchema=True)
df_co2  = spark.read.csv("/app/src/data/owid-co2-data.csv",
                         header=True, inferSchema=True)
```

Ingestão dos dados brutos. O Spark lê os CSVs **de forma distribuída** — os workers recebem partições do arquivo em paralelo. O `inferSchema=True` faz o Spark escanear os dados para detectar os tipos automaticamente (texto, número, data). O caminho `/app/src/data/` é o volume montado pelo Docker.

---

### Célula 2 — ETL e Funções Auxiliares

```python
import matplotlib
matplotlib.use("Agg")
```

Define o backend do Matplotlib como `Agg` — um backend sem interface gráfica. Necessário porque o container não tem display (sem monitor, sem X11). Sem isso, qualquer chamada de plot lançaria um erro.

```python
os.makedirs("/app/src/docs", exist_ok=True)
os.makedirs("/app/src/pdf",  exist_ok=True)
```

Cria os diretórios de saída se ainda não existirem. O `exist_ok=True` evita erro se já existirem.

```python
def salvar_csv(df_spark, nome_arquivo):
    caminho = f"/app/src/docs/{nome_arquivo}"
    df_pd = df_spark.toPandas()
    df_pd.to_csv(caminho, index=False)
    return df_pd
```

Função utilitária que reaparece em todas as perguntas. Ela:
1. Converte o DataFrame Spark para Pandas (`.toPandas()` — coleta todos os dados no nó master)
2. Salva como CSV em `src/docs/`
3. Retorna o DataFrame Pandas para uso imediato nos gráficos

```python
def salvar_pdf(fig, nome_arquivo):
    caminho = f"/app/src/pdf/{nome_arquivo}"
    fig.savefig(caminho, dpi=300, bbox_inches="tight", format="pdf")
    plt.close(fig)
```

Salva o gráfico em PDF com resolução 300 DPI (qualidade para impressão). O `plt.close(fig)` libera a memória da figura — sem isso, figuras se acumulam na memória durante a execução do notebook.

#### ETL dos Dados de Temperatura

```python
df_temp_clean = df_temp.dropna(subset=["AverageTemperature"])
```

Remove todas as linhas onde a temperatura é nula. Sem isso, médias e desvios padrão seriam distorcidos por valores ausentes.

```python
df_temp_clean = (
    df_temp_clean
    .withColumn("dt",    to_date(col("dt"), "yyyy-MM-dd"))
    .withColumn("Year",  year(col("dt")))
    .withColumn("Month", month(col("dt")))
    .withColumn("Latitude",  regexp_replace(col("Latitude"),  "[A-Za-z]", "").cast("float"))
    .withColumn("Longitude", regexp_replace(col("Longitude"), "[A-Za-z]", "").cast("float"))
)
```

Passo a passo das transformações:
- **`to_date`** — converte a string `"1900-01-01"` em tipo Date nativo do Spark
- **`year` e `month`** — extrai o número do ano e mês para facilitar agrupamentos posteriores
- **`regexp_replace`** — remove as letras cardinais das coordenadas: `"51.45N"` vira `"51.45"`, depois o `.cast("float")` converte para número decimal

```python
df_temp_clean.cache()
```

Instrui o Spark a manter este DataFrame em memória após o primeiro uso. Como `df_temp_clean` é a base de todas as 8 análises, sem o cache cada pergunta releria e reprocessaria o arquivo CSV do zero. O cache evita esse retrabalho.

#### ETL dos Dados de CO2

```python
agregados = ["World", "Asia", "Europe", "Africa", "North America",
             "South America", "Oceania", "European Union (27)"]
df_co2_clean = df_co2.filter(~col("country").isin(agregados)).select("country", "year", "co2")
```

Remove as linhas que representam **regiões agregadas** (não países individuais). Se mantivéssemos "World", por exemplo, os números de CO2 seriam contados em dobro — uma vez para cada país e outra vez para o mundo todo. O `.select()` descarta as dezenas de outras colunas do dataset que não serão usadas.

---

### Q1 — Média por Década

**Pergunta:** Como a temperatura média global evoluiu a cada década desde 1900?

```python
df_p1 = df_temp_clean.filter(col("Year") >= 1900)
                     .withColumn("Decade", floor(col("Year") / 10) * 10)
```

A função `floor(Year / 10) * 10` classifica cada ano em sua década:
- 1901 → floor(190.1) × 10 = 1900
- 1957 → floor(195.7) × 10 = 1950
- 2013 → floor(201.3) × 10 = 2010

```python
res_p1 = (
    df_p1.groupBy("Decade")
    .agg(round(avg("AverageTemperature"), 2).alias("Media_Global_Temp"))
    .orderBy("Decade")
)
```

Agrupa por década e calcula a média de **todas as cidades do mundo** para aquela década. O `round(..., 2)` limita a 2 casas decimais. O resultado mostra claramente o aquecimento global ao longo do século.

**Resultado (primeiras linhas):**

| Década | Temp Média |
|--------|-----------|
| 1900 | 17.35°C |
| 1910 | 17.40°C |
| 1920 | 17.55°C |
| 1930 | 17.69°C |
| 1940 | 17.77°C |

**Gráfico:** Linha temporal com marcadores, destacando a tendência de alta.

**Tempo de execução registrado:** ~34s (maior do projeto — é a única query que varre o dataset inteiro sem filtro de país)

---

### Q2 — Anomalias por Continente

**Pergunta:** Quais foram os 10 anos mais quentes de cada continente desde 1974?

```python
mapa = spark.createDataFrame([
    ("Brazil",        "South America"),
    ("United States", "North America"),
    ("France",        "Europe"),
    ("China",         "Asia"),
    ("South Africa",  "Africa"),
    ("Australia",     "Oceania"),
], ["Country", "Continent"])
```

Cria um DataFrame de mapeamento manual — um país representativo por continente. Essa é uma simplificação consciente: em vez de tentar mapear todos os 150+ países para continentes, usamos um país âncora por região.

```python
df_p2 = df_temp_clean.filter(col("Year") >= 1974).join(mapa, "Country")
```

Faz um **join** entre os dados de temperatura e o mapeamento de continentes. Apenas os 6 países do mapa passam — os demais são descartados.

```python
win_p2 = Window.partitionBy("Continent").orderBy(desc("Temp"))
res_p2 = df_p2_agg.withColumn("Rank", rank().over(win_p2)).filter(col("Rank") <= 10)
```

A **Window Function** `rank()` funciona como um "ranking dentro de grupos": para cada continente separadamente, ordena os anos por temperatura decrescente e atribui posição 1, 2, 3... O filtro `<= 10` mantém apenas o Top 10 de cada continente.

**Resultado (África, Top 5):**

| Continente | Ano | Temp | Rank |
|---|---|---|---|
| Africa | 1992 | 17.59°C | 1 |
| Africa | 1999 | 17.51°C | 2 |
| Africa | 2003 | 17.50°C | 3 |

**Gráfico:** Barras com a temperatura máxima histórica (rank 1) de cada continente.

---

### Q3 — Cidades em Risco

**Pergunta:** Quais cidades apresentam maior instabilidade térmica ao longo do tempo?

```python
res_p3 = (
    df_temp_clean.filter(col("Year") >= 1924)
    .groupBy("City", "Country")
    .agg(round(stddev("AverageTemperature"), 4).alias("Instabilidade_Temp"))
    .orderBy(desc("Instabilidade_Temp"))
)
```

O **desvio padrão** da temperatura mede a variação em torno da média. Uma cidade com desvio padrão alto tem temperaturas que oscilam muito ao longo dos anos — sinal de instabilidade climática ou de regime de estações muito marcado.

Os resultados mostram predominância de cidades russas e chinesas no topo, o que faz sentido geográfico: regiões continentais do norte têm invernos extremamente frios e verões quentes, resultando em grande variância anual.

**Resultado (Top 5):**

| Cidade | País | Desvio Padrão |
|---|---|---|
| Heihe | Russia | 16.4084°C |
| Blagoveshchensk | Russia | 16.4084°C |
| Kyzyl | Russia | 16.2968°C |
| Hailar | China | 16.2616°C |
| Yakeshi | China | 16.2616°C |

**Gráfico:** Barras horizontais (mais legível para nomes longos de cidades), Top 15.

---

### Q4 — Correlação nos Trópicos

**Pergunta:** Existe correlação entre a temperatura máxima e mínima estimadas nas regiões tropicais?

```python
df_p4 = df_temp_clean.filter((col("Latitude") >= -23.5) & (col("Latitude") <= 23.5))
```

Filtra apenas as cidades localizadas entre os **Trópicos de Câncer (+23.5°N) e Capricórnio (-23.5°S)** — a faixa equatorial do planeta.

```python
df_p4 = df_p4.withColumn("MaxTemp", col("AverageTemperature") + col("AverageTemperatureUncertainty"))
             .withColumn("MinTemp", col("AverageTemperature") - col("AverageTemperatureUncertainty"))
```

Como o dataset não fornece temperatura máxima e mínima diretamente, elas são **estimadas** usando a margem de incerteza:
- `MaxTemp = média + incerteza` (limite superior da medição)
- `MinTemp = média - incerteza` (limite inferior da medição)

```python
corr_p4 = df_p4.stat.corr("MaxTemp", "MinTemp")
```

Calcula a **correlação de Pearson** entre os dois campos — retorna um número entre -1 e 1. O resultado `0.953` indica correlação positiva muito forte: quando a estimativa de temperatura máxima sobe, a mínima sobe junto, o que é esperado (ambas derivam da mesma temperatura média).

**Resultado:** `Correlação = 0.953539`

**Gráfico:** Dispersão de 500 pontos amostrados com MaxTemp no eixo X e MinTemp no Y.

---

### Q5 — Qualidade dos Dados

**Pergunta:** Quais registros têm qualidade de medição suspeita?

```python
win_p5 = Window.partitionBy("City")
df_p5 = df_temp_clean.withColumn("Media_Historica", avg("AverageTemperature").over(win_p5))
```

Calcula a **média histórica de cada cidade individualmente** usando uma Window Function sem ordenação — ela simplesmente agrega sobre todas as linhas da mesma cidade e propaga o valor para cada linha.

```python
res_p5 = df_p5.filter(
    col("AverageTemperatureUncertainty") > (0.10 * abs(col("Media_Historica")))
)
```

Define "suspeito" como: a margem de erro da medição é maior que 10% da temperatura média histórica daquela cidade. O uso de `abs()` é necessário porque cidades polares podem ter médias históricas negativas — sem o valor absoluto, a comparação seria incorreta.

Por exemplo: se uma cidade tem média histórica de 20°C, registros com incerteza acima de 2°C são marcados como suspeitos.

**Resultado (Abha, Arábia Saudita — exemplo):**

| Data | Cidade | Temp | Incerteza | Média Histórica |
|---|---|---|---|---|
| 1884-09-01 | Abha | 27.233°C | 2.647°C | 24.48°C |

A incerteza de 2.647 é maior que 10% de 24.48 (= 2.448), então este registro é flagado.

**Gráfico:** Histograma com curva KDE mostrando a distribuição das incertezas nos registros flagados.

---

### Q6 — CO2 vs Temperatura

**Pergunta:** Existe relação entre as emissões de CO2 e o aumento da temperatura global?

```python
df_co2_ajustado = df_co2_clean.withColumnRenamed("country", "Country")
                               .withColumnRenamed("year", "Year")
```

Renomeia as colunas do dataset de CO2 para coincidir com as do dataset de temperatura — necessário para o join funcionar corretamente.

```python
df_join = df_temp_country.join(df_co2_ajustado, ["Country", "Year"], "inner")
```

Realiza um **inner join** cruzando os dois datasets pela chave composta `(Country, Year)`. Só entram no resultado os registros que existem em ambas as tabelas — garante que cada linha tenha temperatura e CO2 do mesmo país e ano.

```python
res_p6_grafico = (
    df_join.groupBy("Year")
    .agg(
        round(avg("AvgTemp"), 2).alias("Global_Temp"),
        round(avg("co2"),    2).alias("Global_CO2"),
    )
    .orderBy("Year")
)
```

Depois do join, agrega por ano para obter uma visão global: a temperatura média e o CO2 médio de todos os países para cada ano.

**Resultado (primeiras linhas):**

| Ano | Temp Global | CO2 Global |
|---|---|---|
| 1970 | 18.60°C | 97.35 Mt |
| 1971 | 18.41°C | 101.06 Mt |
| 1972 | 18.48°C | 105.20 Mt |
| 1973 | 18.67°C | 110.71 Mt |

À medida que o CO2 cresce (de 97 para 400+ ao longo das décadas), a temperatura acompanha a tendência — o gráfico de dispersão torna isso visível.

**Gráfico:** Dispersão CO2 × temperatura, evidenciando a correlação positiva.

---

### Q7 — Aceleração Térmica por País

**Pergunta:** Quais países aqueceram mais rápido entre as décadas de 2000 e 2010?

```python
df_p7 = df_temp_clean.filter(col("Year") >= 2000)
                     .withColumn("Decade", floor(col("Year") / 10) * 10)
df_p7_agg = df_p7.groupBy("Country", "Decade").agg(avg("AverageTemperature").alias("Temp"))
```

Calcula a temperatura média de cada país por década (2000–2009 e 2010–2019).

```python
win_p7 = Window.partitionBy("Country").orderBy("Decade")
res_p7 = (
    df_p7_agg
    .withColumn("Temp_Anterior", lag("Temp", 1).over(win_p7))
    .na.drop()
    .withColumn("Aceleracao", round(col("Temp") - col("Temp_Anterior"), 4))
    .orderBy(desc("Aceleracao"))
)
```

A função `lag("Temp", 1)` acessa a linha anterior dentro da partição de cada país. Como cada país tem exatamente 2 décadas (2000 e 2010), o `lag` na linha da década 2010 retorna a temperatura da década 2000. O `.na.drop()` remove a linha da primeira década (que não tem linha anterior — o lag retorna null). A **aceleração** é simplesmente a diferença entre as duas.

**Resultado (Top 5):**

| País | Aceleração |
|---|---|
| Canadá | +0.9425°C / década |
| Iraque | +0.7364°C / década |
| Geórgia | +0.7040°C / década |
| Armênia | +0.7040°C / década |
| Turquia | +0.5939°C / década |

**Gráfico:** Barras do Top 10 países com maior aceleração.

---

### Q8 — Previsão com Machine Learning

**Pergunta:** Qual será a temperatura em São Paulo nos próximos anos?

Esta é a pergunta mais sofisticada — usa **MLlib**, a biblioteca de Machine Learning distribuída do Spark.

```python
from pyspark.ml.regression import LinearRegression
from pyspark.ml.feature import VectorAssembler
```

Importa os módulos de ML do Spark. O `VectorAssembler` é obrigatório porque os algoritmos do MLlib esperam as features em um formato específico (vetor denso).

```python
df_ml = (
    df_temp_clean
    .filter((col("City") == "São Paulo") & (col("Year") >= 2000))
    .groupBy("Year")
    .agg(avg("AverageTemperature").alias("Temp"))
)
```

Filtra apenas São Paulo a partir de 2000 e agrega por ano — um ponto por ano com a temperatura média anual. Isso é o conjunto de treino do modelo.

```python
assembler    = VectorAssembler(inputCols=["Year"], outputCol="features")
df_ml_vector = assembler.transform(df_ml).select("features", col("Temp").alias("label"))
```

O `VectorAssembler` transforma a coluna `Year` em um vetor de features `[2000]`, `[2001]`, etc. O Spark ML exige esse formato mesmo para modelos simples com apenas 1 variável. A coluna target é renomeada para `label` — convenção obrigatória do MLlib.

```python
lr_model = LinearRegression(featuresCol="features", labelCol="label").fit(df_ml_vector)
```

Treina uma **regressão linear simples** (y = ax + b) onde:
- x = Ano
- y = Temperatura

O `.fit()` distribui o cálculo pelo cluster e retorna o modelo treinado.

```python
anos_previsao = spark.createDataFrame([(2024,),(2025,),(2026,),(2027,),(2028,)], ["Year"])
res_p8 = (
    lr_model
    .transform(assembler.transform(anos_previsao))
    .select("Year", round("prediction", 2).alias("Temp_Prevista"))
)
```

Aplica o modelo em anos futuros (2024–2028) para gerar previsões.

**Resultado:**

| Ano | Temperatura Prevista |
|---|---|
| 2024 | 20.27°C |
| 2025 | 20.25°C |
| 2026 | 20.23°C |
| 2027 | 20.21°C |
| 2028 | 20.19°C |

A leve tendência de queda nas previsões reflete o comportamento da série histórica de SP nos anos 2000+ — a regressão linear se ajusta à melhor reta dos dados reais, que tem inclinação ligeiramente negativa nos dados disponíveis.

**Gráfico:** Linha do histórico real (azul) + linha de previsão (vermelho), com legenda.

---

## Script Auxiliar — gerar_grafico.py

O arquivo `src/gerar_grafico.py` é um script Python independente (não usa Spark) para gerar um **dashboard visual** combinando 3 gráficos em uma única imagem PNG.

```python
if not (os.path.exists(caminho_q1) and os.path.exists(caminho_q6) and os.path.exists(caminho_q7)):
    print(f"Erro: Não achei os arquivos!")
    exit()
```

Verifica se os CSVs necessários existem antes de tentar plotar. Depende que o notebook tenha sido executado antes — ele consome os CSVs gerados por Q1, Q6 e Q7.

```python
fig, axes = plt.subplots(1, 3, figsize=(20, 6))
```

Cria uma figura com 3 subplots lado a lado (1 linha × 3 colunas), com 20×6 polegadas de tamanho.

Os 3 gráficos combinados são:
1. **Evolução da temperatura por década** (linha, Q1)
2. **CO2 vs Temperatura** (dispersão, Q6)
3. **Top 10 aceleração térmica** (barras, Q7)

```python
plt.savefig("docs/dashboard_clima.png", dpi=300, bbox_inches='tight')
```

Salva o dashboard como PNG de alta resolução. Diferente do notebook (que salva em `/app/src/`), este script assume execução local com Python na máquina, com caminhos relativos a partir de `src/`.

---

## Saídas Geradas

Após executar o notebook completo, as seguintes saídas são criadas:

### CSVs em `src/docs/`

| Arquivo | Conteúdo |
|---|---|
| `q1_media_decada.csv` | Temperatura média global por década (1900–2010s) |
| `q2_top10_anomalias.csv` | Top 10 anos mais quentes por continente |
| `q3_cidades_risco.csv` | Top 50 cidades por instabilidade térmica |
| `q4_correlacao_tropicos.csv` | Coeficiente de correlação nos trópicos |
| `q5_qualidade_dados.csv` | 100 registros com medições suspeitas |
| `q6_co2_vs_temp.csv` | Temperatura e CO2 médios anuais (1970+) |
| `q7_aceleracao_termica.csv` | Top 50 países por aceleração térmica |
| `q8_previsao_sp.csv` | Previsão de temperatura para SP 2024–2028 |

### PDFs em `src/pdf/`

Um gráfico por pergunta (Q1 a Q8), nomeados `q1_media_decada.pdf` a `q8_previsao_sp.pdf`.

---

## Como Rodar o Projeto

### Pré-requisitos

- Docker instalado e rodando
- Os dois datasets CSV em `src/data/`

### Passo a passo

```bash
# 1. Clonar o repositório
git clone https://github.com/JCsvg/spark-analise-climatica.git
cd spark-analise-climatica

# 2. Colocar os datasets em src/data/
#    GlobalLandTemperaturesByCity.csv  ← Kaggle/Berkeley Earth
#    owid-co2-data.csv                 ← Our World in Data

# 3. Subir o cluster (primeira vez demora 1-2 min para build)
cd docker
docker-compose up --build

# 4. Abrir o Jupyter Lab no navegador:
#    http://localhost:8890  (token: 1234)

# 5. Abrir analise_climatica.ipynb e executar todas as células
#    Run → Run All Cells

# 6. Parar o cluster quando terminar
docker compose down
```

### Interfaces disponíveis enquanto o cluster roda

| Interface | URL | Para que serve |
|---|---|---|
| Jupyter Lab | http://localhost:8890 | Executar o notebook |
| Spark Master UI | http://localhost:8085 | Ver status do cluster e workers |
| Spark App UI | http://localhost:4040 | Monitorar jobs em execução (ativo durante análise) |
| Spark Worker 1 | http://localhost:8081 | Métricas do worker 1 |
| Spark Worker 2 | http://localhost:8082 | Métricas do worker 2 |

---

## Fluxo Completo — Do Dado Bruto ao Resultado

```
Datasets brutos (CSV)
        │
        ▼
┌─────────────────────┐
│   Spark (cluster)   │  ← 1 master + 2 workers em Docker
│                     │
│  ① Ingestão        │  spark.read.csv(...)
│  ② ETL/Limpeza     │  dropna, to_date, regexp_replace, cache
│  ③ 8 Análises      │  groupBy, agg, join, Window, ML
│                     │
└─────────────────────┘
        │
        ▼
  toPandas() + to_csv()
        │
   ┌────┴────┐
   ▼         ▼
src/docs/  src/pdf/
(CSVs)    (Gráficos PDF)
```

O ponto crítico de performance é o `.toPandas()` — neste momento, o Spark coleta todos os dados distribuídos de volta para o nó master. Nas análises maiores (Q1 com décadas de dados globais), esse passo demora ~30 segundos. As análises menores (Q4, correlação simples) completam em menos de 2 segundos.

O `cache()` aplicado ao `df_temp_clean` é crucial: sem ele, cada uma das 8 perguntas releria e reprocessaria o arquivo CSV inteiro do disco, multiplicando o tempo total de execução por 8.
