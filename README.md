# Análise Global de Mudanças Climáticas com Apache Spark

Projeto de análise de dados climáticos (temperatura global e emissões de CO2) usando **Apache Spark** em cluster Docker com **Jupyter Lab**.

---

## Pré-requisitos

- [Docker](https://docs.docker.com/get-docker/) instalado e rodando
- [Docker Compose](https://docs.docker.com/compose/install/) (já vem no Docker Desktop)

---

## Como rodar

### 1. Clonar o repositório

```bash
git clone https://github.com/JCsvg/spark-analise-climatica.git
cd spark-analise-climatica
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

```bash
cd docker
docker compose up --build
```

Aguarde até ver a mensagem de que o Spark Master está pronto (cerca de 1–2 min na primeira vez).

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

## Interfaces disponíveis

| Interface | URL |
|---|---|
| Jupyter Lab | http://localhost:8890 |
| Spark Master UI | http://localhost:8085 |
| Spark App UI | http://localhost:4040 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |

---

## Estrutura do projeto

```
spark-analise-climatica/
├── docker/
│   ├── Dockerfile            # Imagem Python 3.12 + Java 17 + PySpark + Jupyter
│   ├── docker-compose.yml    # 1 master + 2 workers + Jupyter Lab
│   └── requirements.txt      # Dependências Python fixadas
└── src/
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

---

## Parar o cluster

```bash
docker compose down
```
