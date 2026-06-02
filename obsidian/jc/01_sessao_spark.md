# 01 — Sessão Spark e Ingestão dos Dados

Primeiro bloco do notebook. Responsável por inicializar a conexão com o cluster e carregar os dois datasets brutos.

---

## Código comentado

```python
# Módulo padrão do Python para medir tempo de execução
import time

# SparkSession é o único ponto de entrada para qualquer operação Spark
from pyspark.sql import SparkSession

# Encerra sessão anterior se existir — evita conflito ao reexecutar a célula
try:
    spark.stop()          # libera conexão com o cluster e descache memória
except Exception:
    pass                  # NameError se spark não existe ainda — ignora silenciosamente

# Cria (ou reutiliza) a sessão Spark com as configurações do projeto
spark = (
    SparkSession.builder

    # Nome visível na UI do Spark em http://localhost:4040
    .appName("Projeto_Spark_Clima_CO2")

    # Endereço do cluster: protocolo spark:// + hostname do container + porta 7077
    .master("spark://spark-master:7077")

    # Permite parsear datas no formato antigo "yyyy-MM-dd" sem lançar SparkUpgradeException
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")

    # Habilita memória fora do heap da JVM — reduz pausas do Garbage Collector
    .config("spark.memory.offHeap.enabled", "true")

    # Reserva 2 GB de memória off-heap por executor
    .config("spark.memory.offHeap.size", "2g")

    # Constrói a sessão (ou retorna a existente se já houver uma com mesmo nome)
    .getOrCreate()
)

# Lê o CSV de temperaturas — execução LAZY: o arquivo não é lido agora
df_temp = spark.read.csv(
    "/app/src/data/GlobalLandTemperaturesByCity.csv",
    header=True,       # primeira linha = nomes das colunas
    inferSchema=True   # Spark escaneia o arquivo para detectar tipos automaticamente
)

# Lê o CSV de CO2 — mesma lógica: leitura adiada para quando for necessário
df_co2 = spark.read.csv(
    "/app/src/data/owid-co2-data.csv",
    header=True,
    inferSchema=True
)

print("Ingestão concluída com sucesso!")
```

---

## Explicação detalhada

### `import time`

Importa o módulo `time` da biblioteca padrão do Python. Aqui ele é usado só para uma coisa: medir quanto tempo cada query leva. O padrão é `t0 = time.time()` no início de cada questão e `time.time() - t0` no final — a diferença dá os segundos decorridos.

---

### `from pyspark.sql import SparkSession`

`SparkSession` é a **classe central do PySpark**. Antes do Spark 2.0, existiam três objetos separados: `SparkContext` (para RDDs), `SQLContext` (para SQL) e `HiveContext` (para Hive). O `SparkSession` unificou tudo em um só.

Qualquer coisa que o notebook faça — ler arquivos, transformar dados, rodar queries SQL, usar Machine Learning — começa a partir da instância `spark`.

---

### `try: spark.stop() / except Exception: pass`

Esse bloco existe por causa de um comportamento do Jupyter: **o kernel mantém o estado entre execuções**. Se você rodar a célula uma segunda vez, a variável `spark` da execução anterior ainda está viva na memória.

Tentar criar uma nova sessão sobre uma existente pode causar dois problemas:
1. O `.getOrCreate()` devolve a sessão antiga, ignorando as novas configurações
2. Se a sessão anterior tiver configurações conflitantes, Spark lança exceção

**`spark.stop()`** encerra a sessão atual de forma limpa: fecha a conexão com o cluster, libera os executores, descarta os DataFrames em cache e deregistra a sessão do contexto interno do Spark.

**`except Exception: pass`** — na primeira execução do notebook, `spark` não existe como variável. Python lançaria `NameError: name 'spark' is not defined`. O `except Exception` captura qualquer erro (incluindo `NameError`) e o `pass` diz "não faz nada, continua". O resultado é que o bloco é seguro de executar em qualquer situação.

---

### `SparkSession.builder` — o padrão Builder

O `.builder` é um objeto intermediário que implementa o **padrão de design Builder**: você encadeia métodos de configuração, e no final chama um método que constrói o objeto real. Cada método retorna o próprio builder, permitindo o encadeamento.

#### `.appName("Projeto_Spark_Clima_CO2")`

Define o nome da aplicação. Ele aparece:
- Na aba "Running Applications" da Spark Master UI (`http://localhost:8085`)
- No título da Spark App UI (`http://localhost:4040`)
- Nos logs dos workers

Não afeta o funcionamento, mas é essencial para identificar a aplicação — especialmente quando múltiplas estão rodando no mesmo cluster.

#### `.master("spark://spark-master:7077")`

Define **onde** o Spark vai executar os jobs. É o parâmetro mais importante da sessão.

O formato `spark://HOST:PORTA` é o protocolo de comunicação do modo standalone do Spark (sem Hadoop, sem Kubernetes). As partes:

- `spark://` — identifica o protocolo standalone
- `spark-master` — hostname do container master. O Docker Compose cria um DNS interno: qualquer container da mesma rede pode usar o `container_name` como hostname. O Docker resolve `spark-master` para o IP interno do container automaticamente.
- `7077` — porta padrão de comunicação do cluster standalone. A mesma exposta no `docker-compose.yml`.

Se fosse `local[*]`, o Spark rodaria dentro do próprio processo Python, usando todos os cores locais. Com `spark://spark-master:7077`, o processamento acontece de verdade nos workers do Docker.

#### `.config("spark.sql.legacy.timeParserPolicy", "LEGACY")`

O dataset de temperaturas tem datas como `"1750-01-01"`. O Spark 3.0 introduziu um novo parser de datas baseado em `java.time` (Java 8), mais estrito e que rejeita certos formatos que antes eram aceitos.

Definir a política como `LEGACY` restaura o comportamento do Spark 2.x, que usava `java.text.SimpleDateFormat`. Isso faz a função `to_date(col("dt"), "yyyy-MM-dd")` do ETL funcionar corretamente.

Sem essa configuração, ao tentar converter as datas, o Spark lançaria:
```
SparkUpgradeException: You may get a different result due to the upgrading of Spark 3.0
```

#### `.config("spark.memory.offHeap.enabled", "true")` e `.config("spark.memory.offHeap.size", "2g")`

A JVM gerencia memória dentro de uma área chamada **heap**. O problema é que o Garbage Collector precisa pausar toda a execução para limpar objetos não usados — são as "stop-the-world pauses". Em datasets grandes, isso pode causar atrasos de vários segundos.

**Off-heap** é memória alocada diretamente no sistema operacional, fora do controle do GC da JVM. O Spark usa essa área para guardar dados serializados de forma mais eficiente. Como o GC não gerencia essa memória, não há pausas.

- `enabled = true` — habilita o uso de memória off-heap
- `size = 2g` — reserva 2 GB de memória off-heap. Esse espaço é utilizado pelos executores para armazenar dados em trânsito.

#### `.getOrCreate()`

Finaliza a construção. A lógica interna:
1. Verifica se já existe uma sessão ativa com o mesmo `appName`
2. Se sim, retorna ela (por isso o `.stop()` no início é importante — sem ele, as novas configs seriam ignoradas)
3. Se não, cria uma nova sessão com todas as configs encadeadas acima

---

### `spark.read.csv(...)` — Ingestão lazy

```python
df_temp = spark.read.csv("/app/src/data/GlobalLandTemperaturesByCity.csv",
                         header=True, inferSchema=True)
```

#### `spark.read`

É o objeto `DataFrameReader` — o "leitor universal" do Spark. Além de `.csv()`, ele suporta `.json()`, `.parquet()`, `.orc()`, `.jdbc()` e outros formatos.

#### O caminho `/app/src/data/`

O `docker-compose.yml` monta a pasta `src/` local como `/app/src/` dentro do container:
```yaml
volumes:
  - ../src:/app/src
```
Então `/app/src/data/GlobalLandTemperaturesByCity.csv` dentro do container é o mesmo que `src/data/GlobalLandTemperaturesByCity.csv` na sua máquina.

#### `header=True`

Instrui o Spark a usar a primeira linha do CSV como nomes das colunas. Sem isso, as colunas receberiam nomes genéricos: `_c0`, `_c1`, `_c2`, etc.

#### `inferSchema=True`

O Spark faz uma **segunda leitura** do arquivo para detectar o tipo de cada coluna automaticamente:
- Valores como `"1900"` → `IntegerType`
- Valores como `"17.35"` → `DoubleType`
- Valores com texto → `StringType`

Sem `inferSchema=True`, **todas as colunas seriam `StringType`** — operações numéricas como `avg()` e `stddev()` falhariam.

O custo é uma leitura a mais do arquivo. Para produção com datasets muito grandes, define-se o schema manualmente com `StructType`. Aqui, a praticidade justifica o custo.

#### Execução Lazy

Esta linha **não lê o arquivo**. O Spark apenas registra "existe um plano para ler este CSV com estas opções". A leitura real só acontece quando uma **ação** é chamada — `.show()`, `.count()`, `.toPandas()`, etc.

Isso permite ao Spark otimizar: se nas queries seguintes você filtrar apenas 10% das linhas, o Spark pode evitar carregar as outras 90% em memória.
