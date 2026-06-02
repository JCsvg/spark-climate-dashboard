# Q2 — Top 10 Anos Mais Quentes por Continente

**Pergunta:** Quais foram os 10 anos com temperatura mais alta em cada continente desde 1974?

**Ideia:** mapeia um país representativo por continente, filtra os dados desses países, e usa uma Window Function para rankear os anos mais quentes dentro de cada continente separadamente.

---

## Código comentado

```python
t0 = time.time()

# DataFrame de referência criado diretamente no código — sem ler arquivo externo
# Um país representativo por continente (simplificação intencional)
mapa = spark.createDataFrame([
    ("Brazil",        "South America"),
    ("United States", "North America"),
    ("France",        "Europe"),
    ("China",         "Asia"),
    ("South Africa",  "Africa"),
    ("Australia",     "Oceania"),
], ["Country", "Continent"])  # nomes das colunas definidos no segundo argumento

# Filtra a partir de 1974 (cobertura global de CO2 começa a ser consistente nessa época)
# e faz inner join: só países presentes no mapa sobrevivem — resto é descartado
df_p2 = df_temp_clean.filter(col("Year") >= 1974).join(mapa, "Country")

# Agrega por continente e ano — uma temperatura média por (Continente, Ano)
df_p2_agg = (
    df_p2
    .groupBy("Continent", "Year")
    .agg(round(avg("AverageTemperature"), 2).alias("Temp"))
)

# Define a janela: processa cada continente separadamente, do mais quente para o mais frio
win_p2 = Window.partitionBy("Continent").orderBy(desc("Temp"))

res_p2 = (
    df_p2_agg
    # rank() atribui posição 1 ao ano mais quente, 2 ao segundo mais quente, etc.
    # Tudo dentro de cada continente independentemente
    .withColumn("Rank", rank().over(win_p2))
    # Mantém apenas o top 10 de cada continente
    .filter(col("Rank") <= 10)
)

df_g2 = salvar_csv(res_p2, "q2_top10_anomalias.csv")
res_p2.show(5)
print(f"Tempo de execução Q2: {time.time() - t0:.2f}s")


# ── Gráfico ──────────────────────────────────────────────────────────────────

# Filtra só o rank 1 de cada continente — o ano mais quente de cada região
df_g2_top = df_g2[df_g2["Rank"] == 1]

fig, ax = plt.subplots(figsize=(10, 5))

sns.barplot(
    ax=ax,
    data=df_g2_top,
    x="Continent",
    y="Temp",
    palette="Reds_r",     # escala de vermelhos invertida — mais escuro = mais quente
    hue="Continent",      # colore cada barra por continente
    legend=False          # remove legenda redundante (eixo X já mostra o nome)
)

ax.set_title("Q2 – Temperatura Máxima Histórica por Continente",
             fontweight="bold", fontsize=13)
ax.set_xlabel("Continente")
ax.set_ylabel("Temperatura Média (°C)")
plt.tight_layout()
salvar_pdf(fig, "q2_top10_anomalias.pdf")
```

---

## Saída gerada

```
+---------+----+-----+----+
|Continent|Year| Temp|Rank|
+---------+----+-----+----+
|   Africa|1992|17.59|   1|
|   Africa|1999|17.51|   2|
|   Africa|2003| 17.5|   3|
|   Africa|2005|17.44|   4|
|   Africa|1983|17.38|   5|
+---------+----+-----+----+
Tempo de execução Q2: 9.75s
```

---

## Explicação detalhada

### `spark.createDataFrame([...], ["Country", "Continent"])`

Cria um DataFrame diretamente de uma lista de tuplas Python, sem ler nenhum arquivo externo.

O primeiro argumento é a lista de dados — cada tupla é uma linha. O segundo argumento define os nomes das colunas. O resultado é um DataFrame distribuído normal, como qualquer outro no Spark — pode ser usado em joins, filtros, etc.

**Por que um país representativo por continente e não todos os países?**

Mapear os ~150 países do dataset para seus respectivos continentes exigiria ou um arquivo de referência externo ou uma lista muito longa de `when().otherwise()`. Para os objetivos desta análise (mostrar tendências por região), um país representativo é suficiente e muito mais simples. É uma simplificação consciente e adequada para um projeto acadêmico.

---

### `.filter(col("Year") >= 1974).join(mapa, "Country")`

#### `filter(col("Year") >= 1974)`

O corte em 1974 tem dois motivos:
1. A cobertura global de dados climáticos passa a ser mais completa e confiável nessa época
2. O dataset de CO2 (usado nas próximas questões) tem cobertura global consistente a partir dos anos 70

#### `.join(mapa, "Country")`

Realiza um **inner join** (padrão quando o tipo não é especificado) entre `df_temp_clean` e o DataFrame `mapa` usando a coluna `Country` como chave.

**Como o inner join funciona:**

```
df_temp_clean tem linhas para: Brazil, Germany, Japan, France, Brazil, China ...
mapa tem linhas para:          Brazil, United States, France, China, South Africa, Australia

Resultado do join:
  ✓ Brazil    → entra (está no mapa)
  ✗ Germany   → descartada (não está no mapa)
  ✗ Japan     → descartada (não está no mapa)
  ✓ France    → entra (está no mapa)
  ✓ China     → entra (está no mapa)
```

Apenas os 6 países do mapa passam. Cada linha que entra ganha a coluna `Continent` adicional, vinda do mapa.

---

### `groupBy("Continent", "Year").agg(...)`

Agrupa por **duas colunas ao mesmo tempo**: continente e ano. Cada combinação única forma um grupo.

Por exemplo, o grupo `(South America, 1990)` contém todas as medições do Brasil no ano 1990. A média desse grupo representa a temperatura média da "América do Sul em 1990" (pelo país representativo Brasil).

O resultado é uma tabela com uma linha por `(Continente, Ano)`:

```
Continent     | Year | Temp
Africa        | 1974 | 17.01
Africa        | 1975 | 16.89
Africa        | 1976 | 17.12
...
South America | 1974 | 22.35
South America | 1975 | 22.18
...
```

---

### `Window.partitionBy("Continent").orderBy(desc("Temp"))`

Aqui entra o conceito de **Window Function** — uma das funcionalidades mais poderosas do Spark SQL.

**Diferença entre `groupBy` e Window Functions:**

| | `groupBy` | Window Function |
|---|---|---|
| Resultado | Colapsa N linhas em 1 | Mantém todas as linhas, adiciona coluna nova |
| Uso | Calcular uma métrica por grupo | Calcular posição, diferença, valor anterior dentro do grupo |

**`Window.partitionBy("Continent")`**

Define que a janela processa cada continente **de forma independente**. É como criar mini-DataFrames separados por continente e aplicar a função em cada um.

**`.orderBy(desc("Temp"))`**

Dentro de cada partição (continente), ordena as linhas da temperatura mais alta para a mais baixa. O `desc()` inverte a ordem padrão crescente.

A janela `win_p2` é só uma configuração — não faz nada sozinha. É passada para `rank().over(win_p2)`.

---

### `rank().over(win_p2)`

A função `rank()` atribui uma posição numérica para cada linha dentro da janela:

```
Continent     | Year | Temp  | Rank
Africa        | 1992 | 17.59 |  1   ← mais quente da África
Africa        | 1999 | 17.51 |  2
Africa        | 2003 | 17.50 |  3   ← empate em temp → mesmo rank
Africa        | 2005 | 17.50 |  3   ← empate: ambas rank 3, próxima seria rank 5
Africa        | 2007 | 17.44 |  5   ← pula para 5 (não 4) por causa do empate

South America | 2010 | xx.xx |  1   ← mais quente da América do Sul (ranking reinicia)
South America | 2008 | xx.xx |  2
```

**Comportamento em empates:** quando dois anos têm exatamente a mesma temperatura, ambos recebem o mesmo rank. O próximo rank pula o número (se dois são rank 3, o próximo é rank 5). Esse comportamento é o `rank()` padrão — diferente do `dense_rank()`, que não pula números.

`.over(win_p2)` aplica a função dentro de cada partição definida pela janela. O ranking reinicia do zero para cada continente.

---

### `.filter(col("Rank") <= 10)`

Após adicionar a coluna `Rank`, filtra para manter apenas as 10 primeiras posições de cada continente.

Como o ranking é independente por continente (por causa do `partitionBy`), este filtro mantém os top 10 de **cada** continente — não os top 10 globais.

---

### Gráfico — `df_g2[df_g2["Rank"] == 1]`

```python
df_g2_top = df_g2[df_g2["Rank"] == 1]
```

Este é código Pandas (não Spark), rodando após o `.toPandas()` dentro do `salvar_csv()`.

A sintaxe `df[condição]` no Pandas filtra linhas onde a condição é verdadeira. `df_g2["Rank"] == 1` retorna uma série booleana (True/False por linha), e o filtro mantém apenas as linhas True — o top 1 de cada continente.

O resultado é um DataFrame Pandas com 6 linhas — uma por continente, mostrando o ano mais quente e sua temperatura.

---

### `sns.barplot(..., palette="Reds_r", hue="Continent", legend=False)`

#### `palette="Reds_r"`

O Seaborn suporta paletas de cores do Matplotlib. `"Reds"` vai do vermelho mais claro ao mais escuro. O sufixo `_r` inverte a escala — os valores maiores recebem cores mais escuras (vermelho intenso), associando visualmente "mais quente = mais vermelho".

#### `hue="Continent", legend=False`

`hue` é um parâmetro do Seaborn para mapear uma variável a cores. Aqui ele colore cada barra com uma cor diferente por continente. Sem o `hue`, todas as barras seriam da mesma cor.

O `legend=False` remove a legenda que o `hue` geraria automaticamente. Ela seria redundante: o eixo X já mostra o nome do continente diretamente em cada barra.
