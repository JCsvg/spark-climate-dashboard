# analise_climatica.ipynb — Explicação do Código

O notebook é o coração do projeto. Está dividido em 10 blocos: configuração da sessão Spark, ETL e as 8 perguntas analíticas. Cada bloco é explicado aqui em detalhe, linha por linha.

---

## Bloco 1 — Sessão Spark e Ingestão

```python
import time
from pyspark.sql import SparkSession
```

Importa apenas o necessário para este bloco: `time` para medir o tempo de execução das queries, e `SparkSession` que é o ponto de entrada para qualquer operação com Spark.

---

```python
try:
    spark.stop()
except Exception:
    pass
```

Tenta encerrar qualquer sessão Spark que já exista. Em notebooks, se você reexecutar a célula sem encerrar a sessão anterior, o Spark lança um erro dizendo que já existe uma sessão ativa com o mesmo nome. O `try/except` silencia o erro caso não haja nenhuma sessão — é uma proteção para reexecuções.

---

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

Cria a sessão Spark. Cada `.config()` ajusta um comportamento específico:

**`.appName("Projeto_Spark_Clima_CO2")`**
Nome que aparece na UI do Spark em `http://localhost:4040`. Sem isso, o Spark usa um nome genérico.

**`.master("spark://spark-master:7077")`**
Endereço do cluster. O Spark usa esse endereço para conectar o Driver (o notebook) ao Master. Se fosse `local[*]`, o Spark rodaria na própria máquina sem cluster.

**`.config("spark.sql.legacy.timeParserPolicy", "LEGACY")`**
O dataset de temperatura usa datas no formato `"1750-01-01"`. A partir do Spark 3.0, o parser de datas foi reescrito e ficou mais rígido — ele rejeita alguns formatos que antes eram aceitos. A política `LEGACY` restaura o comportamento antigo e permissivo, evitando erros de parsing.

**`.config("spark.memory.offHeap.enabled", "true")` e `.config("spark.memory.offHeap.size", "2g")`**
Por padrão, o Spark gerencia memória dentro do heap da JVM. Com datasets grandes, o garbage collector da JVM pode pausar o processamento para liberar memória (stop-the-world pauses). O off-heap aloca 2 GB de memória fora do heap — o GC não gerencia essa área, então essas pausas são reduzidas.

**`.getOrCreate()`**
Cria a sessão se não existir, ou retorna a existente. O padrão Builder do Spark sempre termina com este método.

---

```python
df_temp = spark.read.csv("/app/src/data/GlobalLandTemperaturesByCity.csv",
                         header=True, inferSchema=True)
df_co2  = spark.read.csv("/app/src/data/owid-co2-data.csv",
                         header=True, inferSchema=True)
```

Lê os dois CSVs como DataFrames distribuídos. Neste ponto, o Spark **não lê o arquivo inteiro** — ele apenas registra que precisa lê-lo (execução lazy). A leitura real acontece quando uma ação como `.show()` ou `.count()` for chamada.

- **`header=True`** — usa a primeira linha como nome das colunas em vez de `_c0`, `_c1`, etc.
- **`inferSchema=True`** — o Spark faz uma passagem pelo arquivo para detectar os tipos de cada coluna automaticamente. Sem isso, tudo seria string.

---

## Bloco 2 — ETL e Funções Auxiliares

```python
import os
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import seaborn as sns
from pyspark.sql.functions import (
    col, avg, round, floor, stddev, rank, lag,
    desc, year, month, to_date, regexp_replace, abs
)
from pyspark.sql.window import Window
```

**`matplotlib.use("Agg")`** — deve ser chamado **antes** de qualquer `import matplotlib.pyplot`. Define o backend como `Agg` (Anti-Grain Geometry), que renderiza gráficos em memória sem precisar de display. Containers Docker não têm servidor gráfico, então qualquer outro backend travaria ao tentar abrir uma janela.

As funções importadas de `pyspark.sql.functions` são as operações colunar do Spark — equivalem a funções SQL mas usadas via Python. O `abs` importado é o do PySpark (não o built-in do Python), necessário para operar sobre colunas de DataFrame.

---

```python
os.makedirs("/app/src/docs", exist_ok=True)
os.makedirs("/app/src/pdf",  exist_ok=True)
```

Cria os diretórios de saída dentro do volume montado. **`exist_ok=True`** evita que o código quebre se os diretórios já existirem de uma execução anterior.

---

```python
def salvar_csv(df_spark, nome_arquivo):
    caminho = f"/app/src/docs/{nome_arquivo}"
    df_pd = df_spark.toPandas()
    df_pd.to_csv(caminho, index=False)
    print(f"  -> CSV salvo: {caminho}")
    return df_pd
```

Função auxiliar chamada ao final de cada análise.

**`df_spark.toPandas()`** — este é o passo mais crítico da função. Ele **coleta** todos os dados distribuídos pelos workers e os traz para a memória do Driver (o processo do Jupyter). É uma operação cara: envolve serialização, transferência de rede e alocação de memória local. Por isso é feito apenas no final, depois que o Spark processou e filtrou os dados.

**`df_pd.to_csv(caminho, index=False)`** — salva como CSV sem incluir o índice numérico do Pandas (0, 1, 2...) como coluna extra.

A função retorna o DataFrame Pandas para ser usado diretamente nos gráficos, evitando uma segunda conversão.

---

```python
def salvar_pdf(fig, nome_arquivo):
    caminho = f"/app/src/pdf/{nome_arquivo}"
    fig.savefig(caminho, dpi=300, bbox_inches="tight", format="pdf")
    plt.close(fig)
    print(f"  -> PDF salvo: {caminho}")
```

**`dpi=300`** — resolução de 300 pontos por polegada, padrão para impressão de qualidade.

**`bbox_inches="tight"`** — ajusta automaticamente as margens para não cortar labels e títulos que ficam fora da área de plotagem padrão.

**`plt.close(fig)`** — libera a figura da memória do Matplotlib. Sem isso, cada gráfico criado acumula na memória durante toda a execução do notebook — com 8 perguntas, isso somaria vários objetos grandes desnecessariamente.

---

### ETL — Temperaturas

```python
df_temp_clean = df_temp.dropna(subset=["AverageTemperature"])
```

Remove linhas onde `AverageTemperature` é nulo. O dataset original tem registros históricos onde a temperatura não foi medida — mantê-los distorceria médias e desvios padrão.

---

```python
df_temp_clean = (
    df_temp_clean
    .withColumn("dt",        to_date(col("dt"), "yyyy-MM-dd"))
    .withColumn("Year",      year(col("dt")))
    .withColumn("Month",     month(col("dt")))
    .withColumn("Latitude",  regexp_replace(col("Latitude"),  "[A-Za-z]", "").cast("float"))
    .withColumn("Longitude", regexp_replace(col("Longitude"), "[A-Za-z]", "").cast("float"))
)
```

**`.withColumn("dt", to_date(col("dt"), "yyyy-MM-dd"))`**
Converte a string `"1900-01-01"` para o tipo `DateType` do Spark. Necessário para poder extrair o ano e o mês com as funções `year()` e `month()`.

**`.withColumn("Year", year(col("dt")))`**
Extrai só o número do ano (ex: `1900`). Muito mais eficiente para `groupBy` e filtros do que trabalhar com a data completa.

**`.withColumn("Month", month(col("dt")))`**
Extrai o número do mês (1–12). Não é usado diretamente nas 8 análises, mas fica disponível caso precisar.

**`regexp_replace(col("Latitude"), "[A-Za-z]", "")`**
O campo `Latitude` no CSV vem como string com letra cardinal: `"51.45N"`, `"23.72S"`. A regex `[A-Za-z]` remove qualquer letra, deixando apenas o número: `"51.45"`. Em seguida, `.cast("float")` converte para número decimal. Sem isso, filtros como `col("Latitude") >= -23.5` não funcionariam.

---

```python
df_temp_clean.cache()
```

Instrui o Spark a persistir este DataFrame em memória após ser computado pela primeira vez. Como `df_temp_clean` é usado nas 8 perguntas seguintes, sem o cache o Spark reprocessaria o CSV inteiro (incluindo todas as transformações acima) em cada query.

Com cache, o fluxo é:
- **Primeira query (Q1):** lê CSV → aplica ETL → guarda em memória → executa Q1
- **Queries seguintes (Q2–Q8):** pega da memória → executa a query (sem reler o CSV)

---

### ETL — CO2

```python
agregados = ["World", "Asia", "Europe", "Africa", "North America",
             "South America", "Oceania", "European Union (27)"]
df_co2_clean = df_co2.filter(~col("country").isin(agregados)).select("country", "year", "co2")
df_co2_clean.cache()
```

**`~col("country").isin(agregados)`**
O `~` é a negação. A expressão seleciona linhas onde o país **não** está na lista. O dataset original inclui linhas para regiões como "World" e "Asia" que são somas dos países individuais. Se mantidas, qualquer agregação global contaria os valores em dobro.

**`.select("country", "year", "co2")`**
O dataset de CO2 tem dezenas de colunas (co2_per_capita, methane, cement_co2, etc.). Selecionar apenas as 3 necessárias reduz a quantidade de dados em memória e melhora a performance dos joins.

---

## Q1 — Média Global por Década

```python
t0 = time.time()
```

Captura o timestamp de início. Usado no final para calcular o tempo de execução da query.

---

```python
df_p1 = df_temp_clean.filter(col("Year") >= 1900).withColumn("Decade", floor(col("Year") / 10) * 10)
```

**`floor(col("Year") / 10) * 10`**
Classifica cada ano na sua década arredondando para baixo:
- `1901 / 10 = 190.1` → `floor(190.1) = 190` → `190 * 10 = 1900`
- `1999 / 10 = 199.9` → `floor(199.9) = 199` → `199 * 10 = 1990`
- `2013 / 10 = 201.3` → `floor(201.3) = 201` → `201 * 10 = 2010`

---

```python
res_p1 = (
    df_p1.groupBy("Decade")
    .agg(round(avg("AverageTemperature"), 2).alias("Media_Global_Temp"))
    .orderBy("Decade")
)
```

**`groupBy("Decade")`** — agrupa todas as linhas com o mesmo valor de `Decade` em um único grupo.

**`avg("AverageTemperature")`** — calcula a média de temperatura para cada grupo. Como o DataFrame tem dados de cidades do mundo todo, esta média representa a temperatura média global da década.

**`round(..., 2)`** — limita o resultado a 2 casas decimais. Sem isso, o Spark retorna precisão de ponto flutuante máxima (ex: `17.349823...`).

**`.alias("Media_Global_Temp")`** — renomeia a coluna resultante (sem isso, o nome seria o verboso `round(avg(AverageTemperature), 2)`).

**`.orderBy("Decade")`** — ordena o resultado cronologicamente para o CSV e o gráfico.

---

```python
fig, ax = plt.subplots(figsize=(10, 5))
sns.lineplot(ax=ax, data=df_g1, x="Decade", y="Media_Global_Temp",
             marker="o", color="firebrick", linewidth=2)
ax.set_title("Q1 – Evolução da Temperatura Média Global por Década",
             fontweight="bold", fontsize=13)
ax.set_xlabel("Década")
ax.set_ylabel("Temperatura Média (°C)")
plt.tight_layout()
salvar_pdf(fig, "q1_media_decada.pdf")
```

**`plt.subplots(figsize=(10, 5))`** — cria uma figura (10 × 5 polegadas) e um eixo. `fig` é o objeto da figura completa, `ax` é a área de plotagem.

**`sns.lineplot(ax=ax, ...)`** — plota uma linha contínua com marcadores circulares (`marker="o"`) em cada ponto de dado. O Seaborn é usado por cima do Matplotlib para estilização mais simples.

**`plt.tight_layout()`** — ajusta automaticamente espaçamentos para evitar que títulos e labels se sobreponham.

---

## Q2 — Anomalias por Continente (Top 10 Anos Mais Quentes)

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

Cria um DataFrame diretamente no código (não de um arquivo). É uma tabela de mapeamento: um país representativo por continente. Usada logo abaixo para um join — a análise só vai processar dados dos 6 países listados aqui.

---

```python
df_p2 = df_temp_clean.filter(col("Year") >= 1974).join(mapa, "Country")
```

**`filter(col("Year") >= 1974)`** — filtra para não trabalhar com dados históricos muito antigos onde a qualidade da medição é menor.

**`.join(mapa, "Country")`** — faz um inner join usando `Country` como chave. Apenas as linhas cujo `Country` aparece na tabela `mapa` ficam no resultado. Linhas de países como Alemanha, Japão, etc. são descartadas.

---

```python
df_p2_agg = df_p2.groupBy("Continent", "Year").agg(round(avg("AverageTemperature"), 2).alias("Temp"))
```

Agrupa por continente e ano, calculando a temperatura média anual de cada continente. Por exemplo: "África em 1992 = média de todas as medições de South Africa em 1992".

---

```python
win_p2 = Window.partitionBy("Continent").orderBy(desc("Temp"))
res_p2 = df_p2_agg.withColumn("Rank", rank().over(win_p2)).filter(col("Rank") <= 10)
```

**`Window.partitionBy("Continent").orderBy(desc("Temp"))`**
Define uma janela de processamento: para cada continente separadamente (`partitionBy`), ordena os anos do mais quente para o mais frio (`orderBy(desc("Temp"))`).

**`rank().over(win_p2)`**
Aplica a função `rank()` dentro de cada janela. O resultado é uma coluna nova onde o ano mais quente de cada continente recebe rank 1, o segundo mais quente recebe rank 2, e assim por diante.

**`.filter(col("Rank") <= 10)`**
Mantém apenas os 10 primeiros de cada continente.

---

```python
df_g2_top = df_g2[df_g2["Rank"] == 1]
fig, ax = plt.subplots(figsize=(10, 5))
sns.barplot(ax=ax, data=df_g2_top, x="Continent", y="Temp",
            palette="Reds_r", hue="Continent", legend=False)
```

**`df_g2[df_g2["Rank"] == 1]`** — filtra apenas o rank 1 (o ano mais quente de cada continente) para o gráfico de barras.

**`palette="Reds_r"`** — paleta de vermelhos invertida (`_r`), do mais escuro para o mais claro. Visualmente associa temperatura alta à cor vermelha intensa.

**`hue="Continent", legend=False`** — o parâmetro `hue` colore cada barra diferente por continente. O `legend=False` remove a legenda redundante (o eixo X já mostra os continentes).

---

## Q3 — Cidades com Maior Instabilidade Térmica

```python
res_p3 = (
    df_temp_clean.filter(col("Year") >= 1924)
    .groupBy("City", "Country")
    .agg(round(stddev("AverageTemperature"), 4).alias("Instabilidade_Temp"))
    .orderBy(desc("Instabilidade_Temp"))
)
```

**`stddev("AverageTemperature")`**
O desvio padrão mede o quanto os valores se afastam da média. Uma cidade tropical como Manaus tem temperatura quase constante ao longo dos meses e anos → desvio padrão baixo. Uma cidade siberiana como Heihe tem -30°C no inverno e +30°C no verão → desvio padrão alto.

O filtro `Year >= 1924` garante que cada cidade tenha pelo menos ~100 anos de dados para o desvio padrão ser estatisticamente significativo.

---

```python
fig, ax = plt.subplots(figsize=(10, 6))
sns.barplot(ax=ax, data=df_g3.head(15), y="City", x="Instabilidade_Temp",
            palette="OrRd_r", hue="City", legend=False, orient="h")
```

**`y="City", x="Instabilidade_Temp", orient="h"`** — barras horizontais. Mais legível para nomes longos de cidades que ficariam sobrepostos em barras verticais.

**`df_g3.head(15)`** — usa apenas os 15 primeiros do DataFrame Pandas (já ordenado por instabilidade decrescente).

---

## Q4 — Correlação nos Trópicos

```python
df_p4 = df_temp_clean.filter((col("Latitude") >= -23.5) & (col("Latitude") <= 23.5))
```

Os Trópicos de Câncer e Capricórnio estão em ±23.5° de latitude. O filtro seleciona apenas cidades dentro dessa faixa equatorial. Isso é possível porque o ETL converteu as strings de latitude (`"23.72S"`) para float (`-23.72`) anteriormente.

---

```python
df_p4 = (
    df_p4
    .withColumn("MaxTemp", col("AverageTemperature") + col("AverageTemperatureUncertainty"))
    .withColumn("MinTemp", col("AverageTemperature") - col("AverageTemperatureUncertainty"))
)
```

O dataset não tem temperatura máxima e mínima diretamente. A **margem de incerteza** é usada como proxy: ela representa o intervalo de confiança da medição. Somando à média, obtém-se o limite superior; subtraindo, o limite inferior. É uma estimativa, não a temperatura real máxima/mínima do dia.

---

```python
corr_p4 = df_p4.stat.corr("MaxTemp", "MinTemp")
```

**`.stat.corr()`** — calcula o coeficiente de correlação de Pearson entre duas colunas. O resultado vai de -1 (correlação negativa perfeita) a +1 (correlação positiva perfeita). O valor `0.953` indica que quando `MaxTemp` sobe, `MinTemp` sobe proporcionalmente — esperado porque ambas derivam da mesma `AverageTemperature`.

---

```python
res_p4 = spark.createDataFrame([("Correlacao_Max_Min_Tropicos", float(corr_p4))], ["Metrica", "Valor"])
salvar_csv(res_p4, "q4_correlacao_tropicos.csv")
```

O resultado da correlação é um único número em Python (float), não um DataFrame. Para seguir o padrão de salvar CSVs, ele é embalado em um DataFrame de uma linha antes de salvar.

---

```python
df_g4 = df_p4.limit(500).toPandas()
fig, ax = plt.subplots(figsize=(8, 6))
sns.scatterplot(ax=ax, data=df_g4, x="MaxTemp", y="MinTemp", alpha=0.4, color="teal", s=25)
```

**`.limit(500)`** — pega apenas 500 linhas para o gráfico. Um scatter plot com milhões de pontos ficaria ilegível e demoraria muito para renderizar.

**`alpha=0.4`** — transparência de 40% nos pontos. Onde há sobreposição de pontos, a cor fica mais intensa, revelando a densidade dos dados.

**`s=25`** — tamanho dos pontos (em pixels²).

---

## Q5 — Qualidade dos Dados

```python
win_p5 = Window.partitionBy("City")
df_p5 = df_temp_clean.withColumn("Media_Historica", avg("AverageTemperature").over(win_p5))
```

**`Window.partitionBy("City")` sem `.orderBy()`**
Diferente das outras Window Functions do projeto, esta não tem ordenação. Isso faz a função `avg()` calcular a média **sobre todas as linhas da cidade**, independente da ordem. O resultado é o mesmo valor propagado para todas as linhas daquela cidade.

O efeito prático: cada linha agora tem uma coluna extra `Media_Historica` com a média histórica de sua cidade.

---

```python
res_p5 = (
    df_p5
    .filter(col("AverageTemperatureUncertainty") > (0.10 * abs(col("Media_Historica"))))
    .select("dt", "City", "AverageTemperature", "AverageTemperatureUncertainty", "Media_Historica")
)
```

**`abs(col("Media_Historica"))`**
O `abs` do PySpark é necessário aqui porque cidades em latitudes extremas (como Yakutsk) podem ter temperatura média histórica **negativa** (ex: -10°C). Sem o valor absoluto, `0.10 * (-10) = -1`, e qualquer incerteza positiva seria maior que -1 — todos os registros da cidade seriam flagados incorretamente.

A regra de negócio é: incerteza > 10% da magnitude da temperatura média = medição suspeita.

---

```python
fig, ax = plt.subplots(figsize=(10, 5))
sns.histplot(ax=ax, data=df_g5, x="AverageTemperatureUncertainty",
             bins=20, color="coral", kde=True)
```

**`kde=True`** — adiciona uma curva de densidade de kernel (KDE) sobre o histograma. Ela suaviza o histograma em uma curva contínua, mostrando a forma da distribuição sem depender do número de bins escolhido.

**`bins=20`** — divide o eixo X em 20 intervalos iguais para o histograma.

---

## Q6 — Correlação CO2 vs Temperatura (Join)

```python
df_co2_ajustado = df_co2_clean.withColumnRenamed("country", "Country").withColumnRenamed("year", "Year")
```

O dataset de temperatura usa `Country` e `Year` com inicial maiúscula. O de CO2 usa `country` e `year` com inicial minúscula. O Spark é case-sensitive para nomes de colunas em joins — sem renomear, a chave do join não coincidiria.

---

```python
df_temp_country = (
    df_temp_clean.filter(col("Year") >= 1970)
    .groupBy("Country", "Year")
    .agg(avg("AverageTemperature").alias("AvgTemp"))
)
```

Antes do join, agrega o dataset de temperatura por `(Country, Year)` — de medições mensais por cidade para uma média anual por país. Isso é necessário porque o CO2 tem granularidade anual/nacional, e o join precisa das chaves em escala equivalente.

---

```python
df_join = df_temp_country.join(df_co2_ajustado, ["Country", "Year"], "inner")
```

**Join com chave composta `["Country", "Year"]`** — uma linha só entra no resultado se o país e o ano existirem em ambos os datasets. Países com dados de temperatura mas sem dados de CO2 (ou vice-versa) são descartados.

---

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

Agrega o resultado do join por ano para obter valores globais: a temperatura média e o CO2 médio de todos os países em cada ano. Um ponto por ano no gráfico.

---

```python
fig, ax = plt.subplots(figsize=(10, 5))
sns.scatterplot(ax=ax, data=df_g6, x="Global_CO2", y="Global_Temp",
                color="darkblue", s=80)
```

Scatter plot com CO2 no eixo X e temperatura no Y. Cada ponto é um ano. O padrão visual esperado é uma nuvem de pontos com tendência ascendente da esquerda para a direita — à medida que o CO2 cresce, a temperatura acompanha.

---

## Q7 — Aceleração Térmica por País

```python
df_p7 = df_temp_clean.filter(col("Year") >= 2000).withColumn("Decade", floor(col("Year") / 10) * 10)
df_p7_agg = df_p7.groupBy("Country", "Decade").agg(avg("AverageTemperature").alias("Temp"))
```

Calcula a temperatura média de cada país por década. Com dados de 2000 em diante e o cálculo de décadas, cada país terá exatamente dois registros: um para 2000–2009 e outro para 2010–2019.

---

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

**`lag("Temp", 1).over(win_p7)`**
A função `lag` acessa o valor da linha anterior dentro da partição. Com a janela ordenada por `Decade`, para a linha da década 2010, o lag retorna o valor da década 2000.

Exemplo para o Canadá:
- Linha 1: Decade=2000, Temp=5.97, Temp_Anterior=null
- Linha 2: Decade=2010, Temp=6.91, Temp_Anterior=5.97

**`.na.drop()`**
Remove as linhas com null — ou seja, remove a linha da primeira década de cada país (onde `Temp_Anterior` é null, pois não há linha anterior).

**`col("Temp") - col("Temp_Anterior")`**
A diferença entre a temperatura da década atual e a anterior é a **aceleração térmica** — quantos graus o país aqueceu de uma década para a outra.

---

```python
fig, ax = plt.subplots(figsize=(10, 5))
sns.barplot(ax=ax, data=df_g7.head(10), x="Country", y="Aceleracao",
            palette="Reds_r", hue="Country", legend=False)
ax.tick_params(axis="x", rotation=45)
```

**`ax.tick_params(axis="x", rotation=45)`** — rotaciona os nomes dos países em 45° para evitar sobreposição. Países com nomes longos ficariam ilegíveis sem rotação.

---

## Q8 — Previsão de Temperatura (Machine Learning)

```python
from pyspark.ml.regression import LinearRegression
from pyspark.ml.feature import VectorAssembler
```

O MLlib do Spark tem sua própria API de machine learning, diferente do scikit-learn. Ela foi projetada para rodar de forma distribuída no cluster.

---

```python
df_ml = (
    df_temp_clean
    .filter((col("City") == "São Paulo") & (col("Year") >= 2000))
    .groupBy("Year")
    .agg(avg("AverageTemperature").alias("Temp"))
)
```

Prepara o conjunto de treino: temperatura média anual de São Paulo de 2000 em diante. O `groupBy("Year")` agrega as medições mensais da cidade em uma única temperatura por ano.

---

```python
assembler    = VectorAssembler(inputCols=["Year"], outputCol="features")
df_ml_vector = assembler.transform(df_ml).select("features", col("Temp").alias("label"))
```

**`VectorAssembler`**
O MLlib exige que as features (variáveis independentes) estejam em uma única coluna do tipo `VectorType`, não como colunas numéricas normais. O `VectorAssembler` faz essa transformação: pega a coluna `Year` (que é um integer) e cria uma coluna `features` onde cada valor é um vetor de um elemento — ex: `[2000]`, `[2001]`, etc.

**`.alias("label")`**
Por convenção do MLlib, a variável dependente (o que queremos prever) deve se chamar `label`.

---

```python
lr_model = LinearRegression(featuresCol="features", labelCol="label").fit(df_ml_vector)
```

**`LinearRegression`**
Treina uma regressão linear simples `y = ax + b`:
- `x` = Ano
- `y` = Temperatura prevista
- `a` = coeficiente angular (inclinação)
- `b` = intercepto

**`.fit(df_ml_vector)`**
Executa o treinamento no cluster. O Spark distribui o cálculo pelos workers. O modelo resultante contém os coeficientes `a` e `b` calculados para melhor ajustar os dados históricos de SP.

O aviso `regParam is zero` indica que não há regularização — para um modelo simples de regressão linear com poucos dados, isso é aceitável.

---

```python
anos_previsao = spark.createDataFrame([(2024,),(2025,),(2026,),(2027,),(2028,)], ["Year"])
res_p8 = (
    lr_model
    .transform(assembler.transform(anos_previsao))
    .select("Year", round("prediction", 2).alias("Temp_Prevista"))
)
```

**`assembler.transform(anos_previsao)`**
O mesmo `assembler` treinado antes transforma os anos futuros no formato de vetor que o modelo espera.

**`lr_model.transform(...)`**
Aplica o modelo treinado — para cada ano futuro, calcula `temperatura = a * ano + b` e armazena o resultado na coluna `prediction`.

---

```python
df_hist         = df_ml.toPandas()
df_prev         = res_p8.toPandas().rename(columns={"Temp_Prevista": "Temp"})
df_hist["Tipo"] = "Histórico"
df_prev["Tipo"] = "Previsão"
df_g8 = pd.concat([df_hist, df_prev], ignore_index=True)
```

Para plotar histórico e previsão na mesma linha, os dois DataFrames são concatenados verticalmente (`pd.concat`). A coluna `Tipo` diferencia de onde veio cada ponto — usada no gráfico para colorir as duas séries diferentemente.

---

```python
fig, ax = plt.subplots(figsize=(10, 5))
for tipo, cor in [("Histórico", "steelblue"), ("Previsão", "tomato")]:
    sub = df_g8[df_g8["Tipo"] == tipo]
    sns.lineplot(ax=ax, data=sub, x="Year", y="Temp",
                 marker="o", color=cor, label=tipo, linewidth=2)
ax.legend()
```

Itera sobre as duas séries e plota cada uma com uma cor diferente no mesmo eixo `ax`. O `label=tipo` define o nome que aparece na legenda. O `ax.legend()` renderiza a legenda com as duas séries identificadas.
