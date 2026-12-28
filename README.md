# Clima e carbono

[**Ver o cluster responder uma pergunta**](https://jcsvg.github.io/spark-climate-dashboard/)

Projeto de Sistemas Distribuídos da UEL. O painel compara temperatura e emissões de CO₂ entre dois países. A análise reúne 6.383 observações de 150 países entre 1970 e 2012.

[![A pergunta 6 respondida pelo cluster com 3 workers](imagens/readme/spark-clima-painel.webp)](https://jcsvg.github.io/spark-climate-dashboard/)

<details>
<summary>Comparar Brasil e Canadá de 1990 a 2012</summary>

![Comparar Brasil e Canadá de 1990 a 2012](imagens/readme/clima.webp)

</details>

## Ferramentas usadas

| Ferramenta | Uso no projeto |
| --- | --- |
| Apache Spark e PySpark | Distribuição do processamento das séries históricas entre os workers. |
| JupyterLab e Matplotlib | Execução das análises e visualização dos resultados no notebook. |
| Python | Exportação das médias anuais e emissões para o painel. |
| TypeScript, HTML e CSS | Seleção dos países e do período no navegador. |
| Docker Compose | Configuração do cluster e do número de workers. |

## Abrir o painel

Com Node.js 22 e Python 3, execute `npm ci` e `npm start`. Abra [localhost:8080](http://localhost:8080). Os dados agregados estão em [web/dados.json](web/dados.json).

## A execução no cluster

O topo do painel reproduz a pergunta 6 rodando com 1 a 4 workers de 1 núcleo, em contêineres na mesma máquina. Cada bloco é uma tarefa lida do log de eventos do Spark, gravada em [web/cluster.json](web/cluster.json). O navegador só reproduz essa gravação.

Na medição de 27/12/2026, num i7-7500U (2 núcleos físicos, 4 threads), a mediana de 3 execuções foi 33,3 s com 1 worker, 28,4 s com 2, 29,0 s com 3 e 38,8 s com 4. Com 3 e 4 workers o tempo não caiu abaixo do medido com 2; a causa não foi isolada.

Para medir de novo, coloque os dois CSVs em `src/data/` e rode `src/medir_cluster.sh`.

## Como interpretar os gráficos

A temperatura é a média aritmética dos registros mensais disponíveis nas cidades de cada país. Uma cidade com mais registros tem maior peso. As emissões anuais aparecem em milhões de toneladas de CO₂. Os intervalos sem observações ficam em branco nos gráficos.

O [exportador](src/exportar_painel.py) reproduz o agrupamento anual da questão 6 do notebook usando a biblioteca padrão de Python. Usa anos completos até 2012, une as fontes por nome do país e ano e exige código ISO e emissões informadas. Para atualizar os dados do painel, coloque os dois CSVs em `src/data/` e rode `python3 src/exportar_painel.py`.

Fontes [Berkeley Earth](https://www.kaggle.com/datasets/berkeleyearth/climate-change-earth-surface-temperature-data) e [Our World in Data](https://github.com/owid/co2-data).

## Pré-requisitos para a análise com Spark e Jupyter

- [Docker](https://docs.docker.com/get-docker/) instalado e rodando
- [Docker Compose](https://docs.docker.com/compose/install/) (já vem no Docker Desktop)

---

## Como rodar

### 1. Clonar o repositório

```bash
git clone https://github.com/JCsvg/spark-climate-dashboard.git
cd spark-climate-dashboard
```

### 2. Adicionar os datasets

Coloque os dois arquivos CSV dentro de `src/data/`:

```
src/data/
├── GlobalLandTemperaturesByCity.csv   # kaggle.com/datasets/berkeleyearth/climate-change-earth-surface-temperature-data
└── owid-co2-data.csv                  # github.com/owid/co2-data
```

> Os dados não estão versionados por serem arquivos grandes.

### 3. Subir o cluster

O `docker-compose.yml` define um único worker por padrão. Use `--scale` para escolher quantos workers subir:

```bash
cd docker

# 1 worker
docker-compose up -d --build --scale spark-worker=1

# 2 workers
docker-compose up -d --build --scale spark-worker=2

# 3 workers
docker-compose up -d --build --scale spark-worker=3
```

Aguarde até o Spark Master estar pronto (cerca de 1–2 min na primeira vez). Acompanhe pelo Spark Master UI em **http://localhost:8085**.

### 4. Acessar o Jupyter Lab

Abra no navegador: **http://localhost:8890**

Token de acesso: `1234`

### 5. Executar o notebook

Abra o arquivo `src/analise_climatica.ipynb` e execute todas as células em ordem (**Run → Run All Cells**).

Ao final, os arquivos gerados estarão em:

```
src/docs/    → CSVs com os resultados das 8 perguntas
src/pdf/     → Gráficos em PDF de cada pergunta
```

---

## Gerenciar workers em tempo de execução

É possível adicionar ou remover workers **enquanto o notebook está rodando**, para observar o comportamento do Spark sob variação do cluster.

### Parar um worker durante a execução

```bash
# Reduz de N para N-1 workers (o Compose remove um deles)
docker-compose up -d --scale spark-worker=1

# Ou parar um container específico pelo nome
docker stop docker-spark-worker-2
```

> O Spark detecta a perda do executor e redistribui as tarefas entre os workers restantes. A execução continua, possivelmente mais lenta.

### Adicionar um worker durante a execução

```bash
# Aumenta o número de workers enquanto o cluster está ativo
docker-compose up -d --scale spark-worker=3
```

> O novo worker se registra automaticamente no Master e começa a receber tarefas nas próximas stages.

Use `docker ps` para ver os nomes exatos dos containers em execução.

---

## Executar sem cache (modo sem otimização)

O notebook usa `.cache()` na célula de **ETL** para manter os DataFrames limpos em memória e evitar releituras do CSV a cada pergunta. Para desabilitar o cache e forçar releitura completa a cada query, comente as duas linhas ao final da célula **"Limpeza (ETL) e Função de Gravação em CSV"**:

```python
# df_temp_clean.cache()   ← comentar esta linha
# df_co2_clean.cache()    ← comentar esta linha
```

> Sem cache, cada pergunta relê e processa o CSV bruto do zero, aumentando significativamente o tempo total de execução. Isso é útil para medir o impacto real do cache.

---

## Interfaces disponíveis

| Interface | URL |
|---|---|
| Jupyter Lab | http://localhost:8890 |
| Spark Master UI | http://localhost:8085 |
| Spark App UI | http://localhost:4040 |

> As UIs individuais dos workers não são expostas pelo `docker-compose.yml`. Monitore os workers pelo Spark Master UI.

---

## Parar o cluster

```bash
docker-compose down
```

---

## Estrutura do projeto

```
spark-climate-dashboard/
├── docker/
│   ├── Dockerfile            # Imagem Python 3.12 + Java 17 + PySpark + Jupyter
│   ├── docker-compose.yml    # 1 master + 1 worker (escale com --scale spark-worker=N)
│   └── requirements.txt      # Dependências Python fixadas
└── src/
    ├── exportar_painel.py
    ├── data/                 # Datasets brutos (não versionados)
    ├── docs/                 # CSVs gerados (não versionados)
    ├── pdf/                  # PDFs gerados (não versionados)
    └── analise_climatica.ipynb  # Notebook principal
```

---

## Perguntas respondidas no notebook

| # | Pergunta |
|---|---|
| Q1 | Média da temperatura global por década (desde 1900) |
| Q2 | Top 10 anos mais quentes por continente |
| Q3 | Cidades com maior instabilidade térmica (desvio padrão) |
| Q4 | Correlação entre temperatura máxima e mínima nas regiões tropicais |
| Q5 | Registros com qualidade de dados suspeita (incerteza > 10%) |
| Q6 | Correlação entre emissões de CO2 e temperatura global |
| Q7 | Ranking de países com maior aceleração de aquecimento por década |
| Q8 | Previsão de temperatura para São Paulo via regressão linear |
