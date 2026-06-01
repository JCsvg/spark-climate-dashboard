# Dockerfile — Explicação Linha por Linha

O `Dockerfile` define a **imagem base** usada pelos 3 containers do projeto (master e os 2 workers). Todos partem da mesma imagem, o que garante ambiente idêntico em todo o cluster.

---

## O arquivo completo

```dockerfile
FROM python:3.12-slim-bookworm

RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
ENV PATH=$PATH:$SPARK_HOME/sbin:$SPARK_HOME/bin
```

---

## Linha por linha

### `FROM python:3.12-slim-bookworm`

Define a imagem base. Três partes no nome:

- **`python:3.12`** — imagem oficial Python na versão 3.12
- **`slim`** — variante enxuta: sem compiladores, sem ferramentas de build, sem pacotes desnecessários. O resultado é uma imagem menor (~50 MB vs ~900 MB da versão completa)
- **`bookworm`** — codinome do Debian 12, o sistema operacional base

Optou-se por essa imagem em vez de uma imagem oficial do Apache Spark porque o PySpark pode ser instalado normalmente via `pip`, como qualquer biblioteca Python. Isso simplifica o controle de versões — você gerencia tudo pelo `requirements.txt`.

---

### `RUN apt-get update && apt-get install -y openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*`

Um único `RUN` com 3 comandos encadeados por `&&`. Importante: cada instrução `RUN` cria uma nova camada na imagem. Encadear tudo em um único `RUN` evita camadas desnecessárias.

**`apt-get update`**
Atualiza o índice de pacotes do sistema operacional — sem isso, `apt-get install` não saberia onde encontrar os pacotes.

**`apt-get install -y openjdk-17-jre-headless procps`**

- **`openjdk-17-jre-headless`** — Java Runtime Environment versão 17, sem componentes gráficos (`headless`). O Apache Spark é escrito em Scala e roda na JVM (Java Virtual Machine) — sem Java, o Spark simplesmente não funciona. O PySpark é essencialmente um wrapper Python que conversa com o núcleo Java do Spark.
- **`procps`** — pacote com utilitários de processo (`ps`, `kill`, `top`). Usado internamente pelos scripts de inicialização do Spark para verificar processos em execução.
- **`-y`** — responde "sim" automaticamente para qualquer confirmação do apt, necessário em builds não-interativos.

**`rm -rf /var/lib/apt/lists/*`**
Apaga o cache de índices do apt após a instalação. Essa pasta pode ter centenas de MB e não serve para nada depois que os pacotes foram instalados. É uma boa prática padrão em Dockerfiles para manter a imagem menor.

---

### `ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`

Define a variável de ambiente `JAVA_HOME` apontando para onde o Java foi instalado. O Spark usa essa variável para localizar a JVM quando precisa iniciar processos Java internamente.

O caminho `/usr/lib/jvm/java-17-openjdk-amd64` é o local padrão onde o Debian instala o OpenJDK 17 em arquitetura `amd64` (x86_64). Em arquitetura ARM (ex: Mac M1/M2), o caminho seria diferente.

---

### `ENV PATH=$PATH:$JAVA_HOME/bin`

Adiciona o diretório de executáveis do Java (`/usr/lib/jvm/java-17-openjdk-amd64/bin`) ao `PATH` do sistema. Isso permite que o comando `java` seja chamado diretamente no terminal sem precisar informar o caminho completo.

---

### `WORKDIR /app`

Define `/app` como diretório de trabalho dentro do container. Todo comando subsequente (COPY, RUN, CMD) passa a ter `/app` como diretório atual. Se o diretório não existir, o Docker o cria automaticamente.

---

### `COPY requirements.txt .`

Copia o arquivo `requirements.txt` da máquina local para o diretório atual dentro do container (o `.` referencia o `WORKDIR`, ou seja, `/app`).

Ele é copiado **antes** do restante do código por uma razão estratégica: o Docker cacheia cada camada. Se o `requirements.txt` não mudar, o Docker reutiliza a camada da instalação do pip em builds futuros, sem reinstalar tudo — builds muito mais rápidos durante o desenvolvimento.

---

### `RUN pip install --no-cache-dir -r requirements.txt`

Instala todas as dependências listadas no `requirements.txt`.

**`--no-cache-dir`** — instrui o pip a não guardar os pacotes baixados em cache local dentro do container. Em um ambiente de produção/container, esse cache nunca seria reutilizado, então ocuparia espaço em disco à toa.

**`-r requirements.txt`** — lê a lista de dependências do arquivo.

Todos os pacotes têm versões fixadas no arquivo (ex: `pyspark==4.1.1`), garantindo que o build seja sempre reprodutível.

---

### `ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark`

Define onde o PySpark foi instalado pelo pip. Quando você instala `pyspark` via pip, os scripts de cluster do Spark (`spark-class`, `spark-submit`, scripts de inicialização de master/worker) ficam dentro do pacote Python, nesse caminho.

Essa variável é usada pelo `docker-compose.yml` nos comandos de inicialização dos containers — `$$SPARK_HOME/bin/spark-class` referencia exatamente esse caminho.

---

### `ENV PATH=$PATH:$SPARK_HOME/sbin:$SPARK_HOME/bin`

Adiciona dois diretórios ao `PATH`:

- **`$SPARK_HOME/bin`** — onde ficam executáveis como `spark-submit`, `spark-shell`, `spark-class`
- **`$SPARK_HOME/sbin`** — onde ficam os scripts de administração do cluster como `start-master.sh`, `start-worker.sh`

Com isso, esses comandos ficam disponíveis diretamente no terminal dentro de qualquer container, sem precisar digitar o caminho completo.
