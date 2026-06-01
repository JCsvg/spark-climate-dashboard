# docker-compose.yml — Explicação Linha por Linha

O `docker-compose.yml` orquestra os 3 containers que formam o cluster Spark. Todos usam a mesma imagem construída pelo `Dockerfile`, mas recebem comandos e configurações diferentes para assumir papéis distintos.

---

## O arquivo completo

```yaml
version: '3.8'

services:
  spark-master:
    build: .
    image: docker_spark-worker
    container_name: spark-master
    command: >
      bash -c "$$SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master --host 0.0.0.0 & jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root --ServerApp.token='1234' --ServerApp.password=''"
    ports:
      - "8890:8888"
      - "8085:8080"
      - "7077:7077"
      - "4040:4040"
    volumes:
      - ../src:/app/src

  spark-worker:
    build: .
    image: docker_spark-worker
    container_name: spark-worker
    command: bash -c "$$SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077"
    environment:
      - SPARK_WORKER_CORES=2
      - SPARK_WORKER_MEMORY=2g
    ports:
      - "8081:8081"
    volumes:
      - ../src:/app/src
    depends_on:
      - spark-master

  spark-worker-2:
    build: .
    image: docker_spark-worker
    container_name: spark-worker-2
    command: bash -c "$$SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077"
    environment:
      - SPARK_WORKER_CORES=2
      - SPARK_WORKER_MEMORY=2g
    ports:
      - "8082:8081"
    volumes:
      - ../src:/app/src
    depends_on:
      - spark-master
```

---

## Estrutura geral

### `version: '3.8'`

Versão da sintaxe do Docker Compose. A versão 3.8 é amplamente compatível e suporta todos os recursos usados aqui (`depends_on`, `environment`, `volumes`, etc.).

---

## Serviço `spark-master`

### `build: .`

Instrui o Compose a construir a imagem a partir do `Dockerfile` presente no diretório atual (`.` = mesma pasta do `docker-compose.yml`, ou seja, `docker/`).

### `image: docker_spark-worker`

Após o build, a imagem gerada recebe este nome. Os outros serviços referenciam o mesmo nome em seus campos `image:`, o que significa que **os 3 containers compartilham exatamente a mesma imagem** — sem reconstruir.

### `container_name: spark-master`

Define o nome do container no Docker e, mais importante, define o **hostname** dele na rede interna do Compose. É por isso que os workers podem se conectar ao master usando `spark://spark-master:7077` — o Docker resolve `spark-master` automaticamente para o IP do container.

### `command`

```yaml
command: >
  bash -c "$$SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master --host 0.0.0.0
           & jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root
             --ServerApp.token='1234' --ServerApp.password=''"
```

O `>` é sintaxe YAML para string multilinha (o conteúdo é tratado como uma linha só, apenas para facilitar a leitura).

O comando executa **dois processos em paralelo** com o operador `&` do shell:

**Processo 1 — Spark Master:**
```
$$SPARK_HOME/bin/spark-class org.apache.spark.deploy.master.Master --host 0.0.0.0
```
- `$$SPARK_HOME` — o `$$` é necessário porque o Compose interpreta `$` como variável própria. `$$` faz o Compose passar um `$` literal para o shell, que então expande `$SPARK_HOME` (definido no `Dockerfile`).
- `spark-class` — script do Spark que inicia processos Java com o classpath correto.
- `org.apache.spark.deploy.master.Master` — a classe Java do processo master.
- `--host 0.0.0.0` — faz o master ouvir em todas as interfaces de rede, não só em `localhost`. Sem isso, seria inacessível de fora do container.

**Processo 2 — Jupyter Lab:**
```
jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root
            --ServerApp.token='1234' --ServerApp.password=''
```
- `--ip=0.0.0.0` — mesmo motivo do master: ouvir em todas as interfaces para ser acessível externamente.
- `--port=8888` — porta interna do container (mapeada para `8890` na máquina local via `ports`).
- `--no-browser` — não tenta abrir um browser (não há navegador no container).
- `--allow-root` — o Jupyter por padrão rejeita execução como usuário root (que é o padrão em containers). Esta flag libera.
- `--ServerApp.token='1234'` — define o token de acesso. Sem o token, qualquer pessoa na rede poderia acessar o Jupyter. O token `1234` é simples propositalmente (uso local/desenvolvimento).
- `--ServerApp.password=''` — desabilita a senha, deixando apenas o token como autenticação.

### `ports`

```yaml
ports:
  - "8890:8888"
  - "8085:8080"
  - "7077:7077"
  - "4040:4040"
```

Formato: `"PORTA_LOCAL:PORTA_CONTAINER"`. O Docker redireciona conexões da porta local para a porta correspondente dentro do container.

| Local | Container | Serviço |
|---|---|---|
| 8890 | 8888 | Jupyter Lab |
| 8085 | 8080 | Spark Master Web UI |
| 7077 | 7077 | Comunicação interna do cluster |
| 4040 | 4040 | Spark Application UI |

A porta `8890` (em vez de `8888`) evita conflito com um Jupyter que possa estar rodando localmente. A `8085` (em vez de `8080`) evita conflito com outros serviços web comuns.

A porta `7077` é a porta de comunicação que os workers usam para se registrar no master e receber tarefas. Ela fica exposta para que o Driver (Jupyter) também possa se conectar ao cluster por essa porta.

### `volumes`

```yaml
volumes:
  - ../src:/app/src
```

Monta a pasta `src/` da máquina local (um nível acima de `docker/`) como `/app/src` dentro do container. Isso cria um **link bidirecional em tempo real**:

- Os CSVs em `src/data/` ficam acessíveis ao notebook como `/app/src/data/`
- Os CSVs e PDFs que o notebook salva em `/app/src/docs/` e `/app/src/pdf/` aparecem imediatamente na sua máquina local

Sem esse volume, seria necessário copiar arquivos para dentro e para fora do container manualmente.

---

## Serviços `spark-worker` e `spark-worker-2`

Os dois workers têm configuração idêntica, exceto pelo `container_name` e pelo mapeamento de porta externo.

### `command`

```yaml
command: bash -c "$$SPARK_HOME/bin/spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077"
```

Inicia o processo Worker do Spark, passando o endereço do master como argumento: `spark://spark-master:7077`.

- `spark-master` é resolvido pelo Docker como o IP interno do container master (via DNS interno do Compose).
- Ao iniciar, o worker se conecta ao master, se registra, e fica aguardando tarefas.

### `environment`

```yaml
environment:
  - SPARK_WORKER_CORES=2
  - SPARK_WORKER_MEMORY=2g
```

Define os recursos que o worker anuncia ao master:

- **`SPARK_WORKER_CORES=2`** — número de núcleos de CPU disponíveis. Controla quantas tasks paralelas o worker pode executar simultaneamente.
- **`SPARK_WORKER_MEMORY=2g`** — memória RAM disponível para o worker. O master usa essa informação para decidir quantas tarefas alocar.

Com 2 workers × 2 cores = **4 cores totais** no cluster. É por isso que as queries no notebook mostram 4 tasks por stage.

### `ports`

```yaml
# worker 1
ports:
  - "8081:8081"

# worker 2
ports:
  - "8082:8081"
```

Ambos os workers expõem a porta `8081` internamente (porta padrão da UI do worker). No worker 2, ela é mapeada para `8082` externamente para evitar conflito com o worker 1.

### `depends_on`

```yaml
depends_on:
  - spark-master
```

Instrui o Compose a iniciar o container `spark-master` antes de iniciar os workers. Se os workers tentassem se conectar ao master antes dele estar pronto, a conexão falharia.

> Observação: `depends_on` garante a **ordem de início** dos containers, não que o serviço dentro do container esteja pronto para receber conexões. Na prática, o master demora poucos segundos para estar operacional, tempo suficiente para os workers subirem.

---

## Como os containers se comunicam

```
┌──────────────────────────────────────────────────────────┐
│                  Rede interna do Compose                 │
│                                                          │
│   ┌───────────────────┐      spark://spark-master:7077   │
│   │   spark-master    │ ◄──────────────────────────────┐ │
│   │  (master + jupyter│                                │ │
│   └───────────────────┘                                │ │
│           ▲                                            │ │
│           │ spark://spark-master:7077                  │ │
│   ┌───────┴───────┐                        ┌───────────┴┐│
│   │ spark-worker  │                        │spark-worker││
│   │  (worker 1)   │                        │   -2       ││
│   └───────────────┘                        └────────────┘│
└──────────────────────────────────────────────────────────┘
         ▲                    ▲
   localhost:8081       localhost:8082
   localhost:8890       localhost:8085
   localhost:4040       localhost:7077
```

O Docker Compose cria automaticamente uma rede privada para os serviços. Dentro dessa rede, cada container é acessível pelo seu `container_name` como hostname.
