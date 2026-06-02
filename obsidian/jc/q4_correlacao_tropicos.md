# Q4 — Correlação de Temperatura nos Trópicos

**Pergunta:** Existe correlação entre a temperatura máxima e mínima estimadas nas cidades tropicais?

**Ideia:** filtrar apenas cidades entre os Trópicos de Câncer e Capricórnio, estimar temperatura máxima e mínima a partir da margem de erro das medições, e calcular a correlação de Pearson entre elas.

---

## Código comentado

```python
t0 = time.time()

# Seleciona apenas cidades dentro da faixa intertropical
# -23.5° = Trópico de Capricórnio (sul), +23.5° = Trópico de Câncer (norte)
# Só funciona porque o ETL converteu "23.72S" → 23.72 (float)
df_p4 = df_temp_clean.filter(
    (col("Latitude") >= -23.5) & (col("Latitude") <= 23.5)
)

df_p4 = (
    df_p4
    # Estimativa do limite superior: média + margem de erro
    .withColumn("MaxTemp", col("AverageTemperature") + col("AverageTemperatureUncertainty"))
    # Estimativa do limite inferior: média - margem de erro
    .withColumn("MinTemp", col("AverageTemperature") - col("AverageTemperatureUncertainty"))
)

# Calcula o coeficiente de correlação de Pearson entre MaxTemp e MinTemp
# Retorna um float Python (não um DataFrame)
corr_p4 = df_p4.stat.corr("MaxTemp", "MinTemp")

# Embala o resultado em um DataFrame de 1 linha para poder salvar como CSV
res_p4 = spark.createDataFrame(
    [("Correlacao_Max_Min_Tropicos", float(corr_p4))],
    ["Metrica", "Valor"]
)
salvar_csv(res_p4, "q4_correlacao_tropicos.csv")

print(f"  Correlação Trópicos: {corr_p4:.6f}")
print(f"Tempo de execução Q4: {time.time() - t0:.2f}s")


# ── Gráfico ──────────────────────────────────────────────────────────────────

# Amostra 500 linhas ANTES do toPandas() — mais eficiente que filtrar depois
# Um scatter com milhões de pontos ficaria ilegível e muito lento para renderizar
df_g4 = df_p4.limit(500).toPandas()

fig, ax = plt.subplots(figsize=(8, 6))

sns.scatterplot(
    ax=ax,
    data=df_g4,
    x="MaxTemp",
    y="MinTemp",
    alpha=0.4,      # 40% de transparência: onde pontos se sobrepõem, cor fica mais escura
    color="teal",   # azul-esverdeado
    s=25            # tamanho dos pontos em pixels² (padrão ~100 — menor = mais pontos visíveis)
)

# Inclui o coeficiente calculado diretamente no título como f-string
ax.set_title(f"Q4 – Correlação MaxTemp × MinTemp nos Trópicos (r={corr_p4:.4f})",
             fontweight="bold", fontsize=12)
ax.set_xlabel("Temperatura Máxima estimada (°C)")
ax.set_ylabel("Temperatura Mínima estimada (°C)")
plt.tight_layout()
salvar_pdf(fig, "q4_correlacao_tropicos.pdf")
```

---

## Saída gerada

```
Correlação Trópicos: 0.953539
Tempo de execução Q4: 1.51s
```

---

## Explicação detalhada

### `filter((col("Latitude") >= -23.5) & (col("Latitude") <= 23.5))`

Seleciona apenas cidades dentro da **faixa intertropical**, delimitada pelos dois trópicos:

- **Trópico de Capricórnio**: latitude -23.5° (sul) — passa pelo sul do Brasil, norte da África do Sul, Austrália
- **Trópico de Câncer**: latitude +23.5° (norte) — passa pelo México, norte da África, Índia

Este filtro só funciona porque o ETL do Bloco 2 transformou as strings `"23.72S"` em floats `23.72`. Sem aquela transformação, `col("Latitude") >= -23.5` lançaria um erro de tipo — você não pode comparar uma string com um número.

#### Por que dois filtros com `&`?

O filtro precisa de **duas condições simultâneas**: latitude maior que -23.5 **E** menor que 23.5. O `&` é o operador lógico AND do PySpark para colunas — diferente do `and` do Python, que não funciona com objetos `Column`.

Os parênteses em volta de cada condição são obrigatórios com `&`:
```python
# CORRETO
(col("Latitude") >= -23.5) & (col("Latitude") <= 23.5)

# ERRO — sem parênteses, Python interpreta a precedência errado
col("Latitude") >= -23.5 & col("Latitude") <= 23.5
```

---

### `MaxTemp` e `MinTemp` — estimando a partir da incerteza

```python
.withColumn("MaxTemp", col("AverageTemperature") + col("AverageTemperatureUncertainty"))
.withColumn("MinTemp", col("AverageTemperature") - col("AverageTemperatureUncertainty"))
```

O dataset não fornece temperatura máxima e mínima diretamente. O que temos é a `AverageTemperatureUncertainty` — a **margem de erro** da medição, que representa o intervalo de confiança a 95%.

**Interpretação:** se uma medição é `20.5°C ± 1.2°C`, então:
- O valor real provavelmente está entre 19.3°C e 21.7°C
- `MaxTemp = 20.5 + 1.2 = 21.7` → limite superior do intervalo
- `MinTemp = 20.5 - 1.2 = 19.3` → limite inferior do intervalo

**Importante:** estas não são as temperaturas máxima e mínima do dia. São os **extremos do intervalo de confiança da medição**. A distinção é sutil mas relevante — é por isso que a questão usa o termo "estimadas" e o gráfico diz "Temperatura Máxima estimada".

---

### `df_p4.stat.corr("MaxTemp", "MinTemp")`

#### `.stat`

É o submódulo de estatísticas do DataFrame Spark. Além de `.corr()`, oferece `.cov()` (covariância), `.crosstab()` (tabela cruzada), `.freqItems()` (itens frequentes) e outros.

#### `.corr(coluna1, coluna2)`

Calcula o **coeficiente de correlação de Pearson** entre duas colunas numéricas. O resultado é um número entre -1 e +1:

```
 +1.0  → correlação positiva perfeita: quando uma sobe, outra sobe igualmente
 +0.7  → correlação positiva forte
  0.0  → sem correlação linear
 -0.7  → correlação negativa forte
 -1.0  → correlação negativa perfeita: quando uma sobe, outra desce igualmente
```

**Por que o resultado é 0.953?**

Porque `MaxTemp` e `MinTemp` são derivadas matematicamente da mesma coluna base (`AverageTemperature`):
- `MaxTemp = AverageTemperature + Uncertainty`
- `MinTemp = AverageTemperature - Uncertainty`

Quando a temperatura média sobe, ambas sobem. Quando desce, ambas descem. Elas **compartilham o mesmo componente dominante** (a temperatura média). A correlação não poderia ser muito diferente de 1.0 — a questão confirma isso numericamente.

O valor não é exatamente 1.0 porque a incerteza (`Uncertainty`) varia de medição para medição — ela não é constante, o que cria pequenas divergências entre os movimentos de `MaxTemp` e `MinTemp`.

---

### `float(corr_p4)`

```python
res_p4 = spark.createDataFrame([("Correlacao_Max_Min_Tropicos", float(corr_p4))], ["Metrica", "Valor"])
```

`.stat.corr()` retorna um tipo numérico da JVM (geralmente `java.lang.Double`). O `float()` converte explicitamente para um float Python padrão antes de usar na criação do DataFrame.

Sem essa conversão, o `spark.createDataFrame()` pode não reconhecer o tipo e lançar um erro de serialização. É uma conversão defensiva necessária na fronteira Python ↔ JVM.

---

### `df_p4.limit(500).toPandas()` — por que amostrar antes de coletar

O DataFrame `df_p4` contém todos os registros históricos de cidades tropicais — potencialmente milhões de linhas.

**Comparação das duas abordagens:**

```python
# Abordagem INEFICIENTE:
df_g4 = df_p4.toPandas()    # traz TODOS os milhões de pontos para o Driver
df_g4 = df_g4.head(500)     # descarta quase tudo depois

# Abordagem EFICIENTE (usada no código):
df_g4 = df_p4.limit(500).toPandas()  # Spark retorna só 500 linhas desde o início
```

`.limit(500)` é executado no cluster antes da coleta. O Spark para de processar após encontrar 500 linhas qualificadas — não percorre o dataset inteiro. O `.toPandas()` então coleta apenas essas 500 linhas.

**Por que 500 é suficiente para o scatter plot?**

Um scatter plot com 500 pontos já mostra claramente o padrão de correlação (uma nuvem de pontos alinhada diagonalmente). Adicionar 10.000 pontos não revelaria nenhuma informação nova — apenas deixaria o gráfico mais lento de renderizar e mais difícil de ler por excesso de sobreposição.

---

### `alpha=0.4` no scatter plot

```python
sns.scatterplot(ax=ax, data=df_g4, x="MaxTemp", y="MinTemp", alpha=0.4, ...)
```

`alpha` controla a **transparência** dos pontos: `0.0` = invisível, `1.0` = completamente opaco.

Com 500 pontos num espaço relativamente pequeno, muitos vão se sobrepor. Com `alpha=1.0`, regiões densas seriam uma mancha sólida — você não conseguiria ver quantos pontos estão sobrepostos. Com `alpha=0.4`:

- Regiões com poucos pontos: cor fraca (transparente)
- Regiões com muitos pontos: cor mais intensa (múltiplas transparências acumulam)

Isso cria um **mapa de densidade visual** sem precisar de nenhum cálculo extra.

---

### `s=25` — tamanho dos pontos

O parâmetro `s` define o tamanho dos pontos em **pixels²** (área, não raio). O padrão do Seaborn é ~100.

Com `s=25` (pontos menores), mais pontos ficam visíveis sem se sobrepor completamente. Pontos grandes com `s=100` em um scatter denso criariam uma mancha sólida onde nenhum ponto individual seria distinguível.

---

### `f"... (r={corr_p4:.4f})"` — coeficiente no título

```python
ax.set_title(f"Q4 – Correlação MaxTemp × MinTemp nos Trópicos (r={corr_p4:.4f})", ...)
```

O coeficiente calculado é inserido diretamente no título via **f-string**. `:.4f` é uma especificação de formato:
- `:` → inicia o formato
- `.4` → 4 casas decimais
- `f` → tipo float

Resultado: `corr_p4 = 0.953539...` → `r=0.9535` no título.

Colocar o coeficiente no título é uma boa prática em visualizações científicas: qualquer pessoa que veja o gráfico tem o número imediatamente, sem precisar consultar o CSV ou o output do notebook.
