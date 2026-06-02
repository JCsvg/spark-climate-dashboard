# 02 — ETL e Funções Auxiliares

Segundo bloco do notebook. Importa as bibliotecas, define as funções de saída, e aplica a limpeza e transformação nos dois datasets. Este bloco é a fundação de todas as 8 questões.

---

## Código comentado

```python
import os
import pandas as pd

# Backend sem interface gráfica — DEVE vir antes de qualquer import do pyplot
import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import seaborn as sns

# Funções de transformação de colunas do Spark SQL
# (diferentes das funções Python — operam sobre objetos Column do DataFrame)
from pyspark.sql.functions import (
    col,            # referencia uma coluna: col("Year")
    avg,            # média aritmética de uma coluna
    round,          # arredonda para N casas decimais
    floor,          # arredonda para baixo (19.9 → 19)
    stddev,         # desvio padrão de uma coluna
    rank,           # posição dentro de uma janela (Window Function)
    lag,            # valor da linha anterior dentro de uma janela
    desc,           # inverte a ordenação: crescente → decrescente
    year,           # extrai o ano de uma coluna DateType
    month,          # extrai o mês de uma coluna DateType
    to_date,        # converte string para DateType
    regexp_replace, # substitui padrão regex dentro de uma string
    abs             # valor absoluto — este é o do PySpark, não o built-in do Python
)

# Classe para definir janelas de processamento nas Window Functions
from pyspark.sql.window import Window

# Cria os diretórios de saída — exist_ok=True evita erro se já existirem
os.makedirs("/app/src/docs", exist_ok=True)
os.makedirs("/app/src/pdf",  exist_ok=True)


def salvar_csv(df_spark, nome_arquivo):
    caminho = f"/app/src/docs/{nome_arquivo}"

    # Coleta todos os dados distribuídos dos workers para a memória do Driver
    df_pd = df_spark.toPandas()

    # index=False evita que o índice numérico do Pandas (0,1,2...) vire coluna no CSV
    df_pd.to_csv(caminho, index=False)

    print(f"  -> CSV salvo: {caminho}")
    return df_pd  # retorna o Pandas para uso imediato nos gráficos


def salvar_pdf(fig, nome_arquivo):
    caminho = f"/app/src/pdf/{nome_arquivo}"

    fig.savefig(
        caminho,
        dpi=300,              # 300 pontos por polegada — qualidade para impressão
        bbox_inches="tight",  # expande a borda para não cortar títulos/labels
        format="pdf"
    )

    plt.close(fig)  # libera a figura da memória — sem isso acumula com 8 questões
    print(f"  -> PDF salvo: {caminho}")


# Define estilo visual padrão para todos os gráficos criados a partir daqui
sns.set_theme(style="whitegrid")


# ── ETL: Temperaturas ────────────────────────────────────────────────────────

# Remove linhas sem temperatura (não afeta colunas com outros nulls)
df_temp_clean = df_temp.dropna(subset=["AverageTemperature"])

df_temp_clean = (
    df_temp_clean

    # Converte "1900-01-01" (string) → Date nativo do Spark
    .withColumn("dt", to_date(col("dt"), "yyyy-MM-dd"))

    # Extrai o número do ano da data — facilita filtros e groupBy
    .withColumn("Year", year(col("dt")))

    # Extrai o número do mês (1–12) — disponível para análises mensais
    .withColumn("Month", month(col("dt")))

    # Remove letras cardinais ("51.45N" → "51.45") e converte para float
    .withColumn("Latitude",  regexp_replace(col("Latitude"),  "[A-Za-z]", "").cast("float"))

    # Mesma transformação para Longitude ("9.95E" → 9.95)
    .withColumn("Longitude", regexp_replace(col("Longitude"), "[A-Za-z]", "").cast("float"))
)

# Persiste em memória RAM dos workers — evita reler o CSV para cada uma das 8 questões
df_temp_clean.cache()


# ── ETL: CO2 ─────────────────────────────────────────────────────────────────

# Regiões agregadas — se mantidas, CO2 seria contado em dobro nos joins
agregados = ["World", "Asia", "Europe", "Africa", "North America",
             "South America", "Oceania", "European Union (27)"]

df_co2_clean = (
    df_co2
    # ~ inverte o isin: mantém linhas onde o país NÃO está na lista
    .filter(~col("country").isin(agregados))
    # Descarta ~50 colunas desnecessárias — mantém só as usadas no projeto
    .select("country", "year", "co2")
)

df_co2_clean.cache()

print("ETL concluído!")
```

---

## Explicação detalhada

### `matplotlib.use("Agg")`

Esta linha **precisa vir antes** de qualquer `import matplotlib.pyplot`. Ela define o **backend** — o motor que o Matplotlib usa para renderizar os gráficos.

O backend padrão tenta se conectar a um servidor gráfico do sistema operacional (X11 no Linux, Quartz no macOS) para abrir janelas. O container Docker não tem ambiente gráfico — não há monitor, não há servidor de janelas. Se o backend padrão fosse usado, o Matplotlib tentaria abrir uma janela e travaria com um erro de conexão.

**`Agg`** (Anti-Grain Geometry) renderiza gráficos diretamente em memória como imagem bitmap, sem precisar de nenhuma janela. O resultado só existe em RAM até ser salvo em arquivo — perfeito para containers e servidores.

---

### `from pyspark.sql.functions import (...)`

Estas funções são diferentes das funções Python comuns. Elas operam sobre objetos `Column` do Spark e são executadas de forma distribuída nos workers.

Destaque para o **`abs`**: ele tem o mesmo nome que o `abs()` built-in do Python, mas são completamente diferentes:

```python
# abs do Python — opera sobre um número
abs(-5)  # retorna 5

# abs do PySpark — opera sobre uma coluna inteira do DataFrame
abs(col("Media_Historica"))  # retorna uma expressão Column
```

Importar `abs` do PySpark **sobrescreve** o `abs` built-in neste escopo. Se precisar do `abs` do Python depois deste import, seria necessário usar `__builtins__['abs']` ou reimportar.

---

### `from pyspark.sql.window import Window`

A classe `Window` define **janelas de processamento** para as Window Functions (`rank`, `lag`, `avg` com `.over()`). Uma janela especifica:
- **`partitionBy`** — como dividir as linhas em grupos independentes
- **`orderBy`** — como ordenar as linhas dentro de cada grupo

Ela é usada nas Q2, Q3, Q5 e Q7.

---

### `os.makedirs(..., exist_ok=True)`

Cria os diretórios `/app/src/docs` e `/app/src/pdf` dentro do volume montado.

`exist_ok=True` é um detalhe importante: sem ele, se o diretório já existir (numa segunda execução do notebook), `os.makedirs` lançaria `FileExistsError`. Com `exist_ok=True`, a operação é idempotente — pode ser executada quantas vezes quiser.

---

### `def salvar_csv(df_spark, nome_arquivo)`

Função auxiliar reutilizada ao final de todas as 8 questões.

#### `df_spark.toPandas()`

Esta é a operação mais importante (e potencialmente mais lenta) da função. O que acontece internamente:

1. O Driver (Jupyter) envia uma mensagem aos workers: "me mande todas as partições"
2. Cada worker **serializa** seus dados (converte para formato de bytes transmissível pela rede)
3. Os dados viajam pela rede interna do Docker do worker para o Driver
4. O Driver **deserializa** e monta um único DataFrame Pandas na memória local

Por isso o projeto sempre filtra e agrega ao máximo no Spark antes de chamar `.toPandas()` — quanto menor o resultado, mais rápida e segura a coleta. Uma coleta de um DataFrame com milhões de linhas poderia estourar a memória do Driver.

#### `df_pd.to_csv(caminho, index=False)`

O `index=False` é necessário porque o Pandas adiciona automaticamente um índice numérico (0, 1, 2, 3...) como primeira coluna de cada linha. Sem esse parâmetro, o CSV teria uma coluna extra sem nome contendo esses números, que não fazem parte dos dados.

#### `return df_pd`

Retornar o DataFrame Pandas evita uma segunda chamada `.toPandas()` no código da questão — os dados já foram coletados, então retorná-los reaproveita o trabalho.

---

### `def salvar_pdf(fig, nome_arquivo)`

#### `dpi=300`

DPI = "dots per inch" (pontos por polegada). Quanto maior o DPI, mais detalhado e nítido o arquivo gerado.

- Tela de monitor: 72–96 DPI
- Impressão de qualidade: 300 DPI
- Impressão profissional: 600+ DPI

Com 300 DPI, o PDF pode ser impresso em tamanho A4 ou incluído em um relatório sem perda de qualidade.

#### `bbox_inches="tight"`

Por padrão, o Matplotlib salva exatamente a área da figura definida pelo `figsize`. Elementos que ficam fora dessa área (títulos longos, labels nos eixos, legendas posicionadas nas bordas) são cortados.

`"tight"` faz o Matplotlib calcular o menor retângulo que envolve todos os elementos visíveis e usa esse como área de salvamento — nada é cortado.

#### `plt.close(fig)`

O Matplotlib mantém uma lista interna de todas as figuras abertas. Se não fechar, cada questão adiciona um objeto `Figure` a essa lista. Com 8 questões, haveria 8 figuras em memória ao final do notebook.

Além do desperdício de memória, algumas versões do Matplotlib emitem um aviso quando há muitas figuras abertas ao mesmo tempo. `plt.close(fig)` remove a figura da lista interna e libera a memória.

---

### `sns.set_theme(style="whitegrid")`

Define o tema visual do Seaborn globalmente. Qualquer gráfico criado depois desta linha usará automaticamente o estilo `whitegrid`.

**`whitegrid`** = fundo branco + linhas de grade horizontais e verticais em cinza claro. Melhora a leitura de valores em gráficos de barras (você consegue traçar visualmente uma barra até o eixo Y) e linhas (consegue comparar pontos distantes).

Outros estilos disponíveis: `darkgrid`, `dark`, `white`, `ticks`.

---

### ETL das Temperaturas — `dropna`

```python
df_temp_clean = df_temp.dropna(subset=["AverageTemperature"])
```

O dataset histórico do Berkeley Earth tem lacunas: meses em que certas cidades não foram medidas. Manter linhas com `AverageTemperature = null` corromperia os cálculos:

- `avg()` em colunas com nulos: o Spark ignora os nulos na média, mas isso pode distorcer o resultado para cidades com muitos dados ausentes
- `stddev()` também ignora nulos, mas com poucos valores reais o desvio padrão pode ser inflado ou deflado artificialmente

O `subset=["AverageTemperature"]` é preciso: remove a linha **apenas** se aquela coluna específica for nula. Outras colunas (como `AverageTemperatureUncertainty`) podem ter nulos sem que a linha seja removida.

---

### ETL das Temperaturas — `.withColumn()` encadeado

O método `.withColumn(nome, expressão)` adiciona ou substitui uma coluna. Se o nome já existe no DataFrame, substitui; se é novo, adiciona. Retorna sempre um **novo DataFrame** — DataFrames do Spark são imutáveis.

As 5 chamadas encadeadas descrevem uma sequência de transformações que o Spark vai executar. Internamente, elas formam um único **plano de execução** (DAG) — não são executadas uma por vez, mas combinadas em um único passo.

#### `to_date(col("dt"), "yyyy-MM-dd")`

Converte a coluna `dt` de `StringType` para `DateType`.

Antes: `"1900-01-01"` (string — não se pode extrair o ano diretamente)
Depois: `Date(1900-01-01)` (tipo nativo — `year()` e `month()` funcionam)

O segundo argumento `"yyyy-MM-dd"` é o **padrão de formato** que diz como a string está estruturada. A configuração `LEGACY` na SparkSession foi necessária exatamente para este passo funcionar em datas históricas antigas.

#### `year(col("dt"))` e `month(col("dt"))`

Extraem partes numéricas da data convertida. Criam colunas separadas para facilitar filtros e agrupamentos:

- Em vez de `year(col("dt")) >= 1900` em todas as queries → basta `col("Year") >= 1900`
- Em vez de `groupBy(year(col("dt")))` → basta `groupBy("Year")`

#### `regexp_replace(col("Latitude"), "[A-Za-z]", "").cast("float")`

O dataset de temperatura armazena coordenadas geográficas como strings com letra cardinal:
```
"51.45N"   → norte
"23.72S"   → sul
"118.82E"  → leste
"46.64W"   → oeste
```

**`regexp_replace(coluna, padrão, substituição)`** aplica uma substituição por expressão regular:
- `"[A-Za-z]"` — padrão: qualquer letra maiúscula ou minúscula (classe de caracteres)
- `""` — substitui por string vazia (remove a letra)

Resultado: `"51.45N"` → `"51.45"`, `"23.72S"` → `"23.72"`

**`.cast("float")`** converte a string numérica resultante para ponto flutuante.

Resultado final: `"51.45N"` → `51.45` (float positivo), `"23.72S"` → `23.72` (float positivo)

**Atenção:** a letra `S` (sul) e `W` (oeste) são removidas, mas o número permanece positivo. Para filtros geográficos precisos (como na Q4), seria necessário inverter o sinal para coordenadas sul/oeste. Neste projeto, o filtro da Q4 usa valores absolutos de latitude (`>= -23.5` e `<= 23.5`), o que funciona mesmo sem a inversão de sinal — mas é uma limitação a notar.

---

### `df_temp_clean.cache()`

O `.cache()` instrui o Spark a **persistir** este DataFrame em memória RAM dos workers após ser materializado pela primeira vez.

**Por que é crítico aqui:** `df_temp_clean` é a entrada de todas as 8 questões. Sem cache, o fluxo seria:

```
Q1: lê CSV → dropna → 5 withColumns → filtra/agrupa para Q1  (lento)
Q2: lê CSV → dropna → 5 withColumns → filtra/agrupa para Q2  (lento, repete tudo)
Q3: lê CSV → dropna → 5 withColumns → filtra/agrupa para Q3  (lento, repete tudo)
...
```

Com cache, o fluxo é:

```
Q1: lê CSV → dropna → 5 withColumns → SALVA EM MEMÓRIA → agrupa para Q1
Q2:                                    PEGA DA MEMÓRIA  → agrupa para Q2  (rápido)
Q3:                                    PEGA DA MEMÓRIA  → agrupa para Q3  (rápido)
...
```

A primeira query (Q1) ainda lê o CSV e aplica o ETL — ela é quem "materializa" o cache. As queries seguintes encontram os dados prontos.

**Como o cache é distribuído:** cada worker guarda em sua RAM as **partições** que estão sob sua responsabilidade. O cache não centraliza tudo no Driver — fica distribuído no cluster, exatamente onde será processado.

---

### ETL do CO2 — `~col("country").isin(agregados)`

```python
df_co2_clean = df_co2.filter(~col("country").isin(agregados)).select("country", "year", "co2")
```

#### Por que filtrar agregados?

O dataset do Our World in Data inclui linhas para regiões geográficas além de países:

```
country          | year | co2
World            | 2000 | 24000   ← soma de todos os países
North America    | 2000 | 6000    ← soma dos países da América do Norte
United States    | 2000 | 5800    ← país individual
Canada           | 2000 | 180     ← país individual
...
```

Se mantidas, qualquer cálculo de média global de CO2 contaria:
- Os EUA uma vez como país individual
- Uma vez dentro de "North America"
- Uma vez dentro de "World"

A distorção seria enorme. O filtro garante que só países individuais entrem nas análises.

#### `col("country").isin(agregados)`

Retorna `true` para cada linha cujo `country` está na lista `agregados`.

#### `~` (til)

Operador de negação lógica do PySpark para colunas booleanas. Inverte o resultado: `true → false`, `false → true`.

Combinados: `filter(~col("country").isin(agregados))` = "mantém linhas onde o país NÃO está na lista".

#### `.select("country", "year", "co2")`

O dataset de CO2 tem ~50 colunas: `co2_per_capita`, `methane`, `nitrous_oxide`, `cement_co2`, `coal_co2`, `oil_co2`, etc. O projeto usa apenas 3. Selecionar só as necessárias reduz o volume de dados em memória e melhora a performance dos joins — o Spark não precisa carregar colunas que jamais serão lidas.
