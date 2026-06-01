# Usa a mesma versão do seu ambiente local
FROM python:3.12-slim-bookworm

# Instala o Java 17 e utilitários de sistema
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

# Configura o JAVA_HOME (boa prática para o Spark)
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Define o diretório de trabalho dentro do contêiner
WORKDIR /app

# Copia o arquivo de dependências da raiz para o contêiner
COPY requirements.txt .

# Instala as dependências exatas do seu projeto
RUN pip install --no-cache-dir -r requirements.txt

# Configura as variáveis de ambiente para os scripts de cluster do PySpark
ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
ENV PATH=$PATH:$SPARK_HOME/sbin:$SPARK_HOME/bin