# Q3 — Cidades com Maior Instabilidade Térmica

**Pergunta:** Quais cidades apresentam maior variação de temperatura ao longo dos anos?

**Ideia:** calcular o desvio padrão da temperatura histórica de cada cidade — cidades com desvio alto têm clima instável, com grandes oscilações entre períodos quentes e frios.

---

## Código comentado

```python
t0 = time.time()

res_p3 = (
    df_temp_clean
    # Filtra a partir de 1924 para garantir pelo menos ~100 anos de dados por cidade
    # (desvio padrão sobre poucos anos não é estatisticamente representativo)
    .filter(col("Year") >= 1924)

    # Agrupa por cidade E país — evita conflito entre cidades de mesmo nome em países diferentes
    .groupBy("City", "Country")

    # stddev = desvio padrão da temperatura ao longo de todos os anos
    # round(..., 4) = 4 casas decimais para preservar precisão na comparação
    .agg(round(stddev("AverageTemperature"), 4).alias("Instabilidade_Temp"))

    # Ordena do maior desvio padrão para o menor (mais instável primeiro)
    .orderBy(desc("Instabilidade_Temp"))
)

# Salva apenas as top 50 — o resultado completo teria milhares de cidades desnecessárias
df_g3 = salvar_csv(res_p3.limit(50), "q3_cidades_risco.csv")
res_p3.show(5)
print(f"Tempo de execução Q3: {time.time() - t0:.2f}s")


# ── Gráfico ──────────────────────────────────────────────────────────────────

fig, ax = plt.subplots(figsize=(10, 6))  # altura maior (6) para acomodar nomes longos

sns.barplot(
    ax=ax,
    data=df_g3.head(15),          # top 15 do DataFrame Pandas já ordenado
    y="City",                      # cidade no eixo Y (barras horizontais)
    x="Instabilidade_Temp",        # valor no eixo X
    palette="OrRd_r",              # paleta laranja-vermelho invertida
    hue="City",                    # cor diferente por cidade
    legend=False,
    orient="h"                     # "h" = barras horizontais (mais legível para nomes longos)
)

ax.set_title("Q3 – Top 15 Cidades com Maior Instabilidade Térmica",
             fontweight="bold", fontsize=13)
ax.set_xlabel("Desvio Padrão (°C)")
ax.set_ylabel("Cidade")
plt.tight_layout()
salvar_pdf(fig, "q3_cidades_risco.pdf")
```

---

## Saída gerada

```
+---------------+-------+------------------+
|           City|Country|Instabilidade_Temp|
+---------------+-------+------------------+
|          Heihe| Russia|           16.4084|
|Blagoveshchensk| Russia|           16.4084|
|          Kyzyl| Russia|           16.2968|
|         Hailar|  China|           16.2616|
|        Yakeshi|  China|           16.2616|
+---------------+-------+------------------+
Tempo de execução Q3: 3.86s
```

---

## Explicação detalhada

### `filter(col("Year") >= 1924)`

O corte em 1924 garante que cada cidade tenha pelo menos **~100 anos de dados** para o cálculo do desvio padrão (1924 a 2013 = ~90 anos de observações mensais = ~1.080 medições por cidade).

**Por que isso importa para o desvio padrão:**

O desvio padrão mede a dispersão em torno da média. Com poucos dados, um único evento extremo pode inflar artificialmente o desvio padrão. Uma cidade que teve um inverno excepcionalmente frio em apenas 3 dos seus 10 anos de dados poderia aparecer como "extremamente instável", quando na verdade foi um evento pontual.

Com ~100 anos de dados, o desvio padrão reflete o **padrão climático real** da cidade, não anomalias pontuais.

---

### `groupBy("City", "Country")`

Agrupa por cidade **e** país juntos — a chave composta é necessária porque existem cidades com o mesmo nome em países diferentes:

- `Springfield` existe nos EUA, Austrália e Reino Unido
- `San José` existe no Brasil, Costa Rica, México e outros países

Usar só `groupBy("City")` misturaria dados de cidades homônimas em países diferentes no mesmo grupo, gerando um desvio padrão sem sentido. A chave composta `(City, Country)` garante que cada grupo corresponde a uma única cidade real.

---

### `stddev("AverageTemperature")`

O **desvio padrão** (σ) mede o quanto os valores de uma coluna se afastam da média histórica dessa cidade.

**Fórmula conceitual:**
```
σ = √( Σ(xi - média)² / (n - 1) )

onde:
  xi    = cada temperatura medida
  média = temperatura média histórica da cidade
  n     = número total de medições
```

**Interpretação prática:**

Uma cidade com desvio padrão de 16°C (como Heihe, Rússia) tem temperaturas que oscilam, na média, 16 graus acima e abaixo da sua média histórica. Isso significa verões extremamente quentes (+35°C) e invernos extremamente frios (-30°C) — um regime continental severo típico da Sibéria.

Uma cidade tropical como Manaus (Brasil) tem desvio padrão próximo de 1–2°C — a temperatura quase não varia ao longo do ano.

**Desvio padrão alto = instabilidade climática** → mais difícil de adaptar infraestrutura, agricultura e saúde pública a extremos climáticos variáveis.

---

### `round(stddev(...), 4)`

Usa 4 casas decimais (em vez de 2 como nas outras queries) para preservar a precisão na comparação entre cidades. Com apenas 2 casas, várias cidades empatariam em `16.41` e a ordenação seria arbitrária. Com 4 casas, diferenças sutis ficam visíveis: `16.4084` vs `16.2968` vs `16.2616`.

---

### `orderBy(desc("Instabilidade_Temp"))`

Ordena do maior desvio padrão para o menor. O `desc()` inverte a ordem padrão crescente do `orderBy`. Sem ele, as cidades com menor instabilidade (mais estáveis) apareceriam primeiro — o oposto do objetivo da análise.

---

### `res_p3.limit(50)` antes de `.toPandas()`

**Por que `.limit(50)` e não `.head(50)` depois do `.toPandas()`?**

```python
# Forma INEFICIENTE:
df_pd = res_p3.toPandas()   # coleta MILHARES de cidades para o Driver
df_pd.head(50)              # descarta a maioria depois

# Forma EFICIENTE (usada no código):
salvar_csv(res_p3.limit(50), ...)   # Spark retorna apenas 50 linhas antes de coletar
```

O `.limit(50)` é executado **no cluster** — o Spark retorna apenas 50 linhas ao Driver. O `.toPandas()` então coleta apenas essas 50 linhas, em vez de milhares. Isso reduz significativamente o tráfego de rede e o uso de memória no Driver.

---

### Resultado e interpretação

```
Heihe, Russia           → 16.4084°C de desvio padrão
Blagoveshchensk, Russia → 16.4084°C
Kyzyl, Russia           → 16.2968°C
Hailar, China           → 16.2616°C
Yakeshi, China          → 16.2616°C
```

Todas as cidades no topo são da **região continental do nordeste asiático**: Sibéria e norte da China. Estas regiões têm o regime climático continental mais extremo do mundo:

- Verão: temperaturas de +35°C a +40°C
- Inverno: temperaturas de -40°C a -50°C
- Amplitude anual: até 80°C de diferença entre o mês mais quente e o mais frio

Esse regime resulta em desvio padrão altíssimo quando calculado sobre todas as medições mensais ao longo de décadas.

---

### Gráfico — barras horizontais

```python
sns.barplot(ax=ax, data=df_g3.head(15), y="City", x="Instabilidade_Temp",
            orient="h")
```

#### Por que barras horizontais?

Com barras **verticais** (`x="City"`), os nomes das cidades ficariam no eixo X. Nomes longos como `"Blagoveshchensk"` se sobreporiam aos vizinhos mesmo com rotação. A solução é inverter: colocar as cidades no eixo Y (barras horizontais, `orient="h"`), onde cada nome tem sua própria linha e não compete com os vizinhos.

#### `df_g3.head(15)`

`head(15)` no Pandas retorna as primeiras 15 linhas do DataFrame. Como o DataFrame foi ordenado por desvio padrão decrescente (no `orderBy` do Spark), as 15 primeiras são as 15 mais instáveis — exatamente o que queremos no gráfico.

Mostramos 15 no gráfico (em vez de 50 do CSV) porque mais barras tornariam o gráfico ilegível — as barras ficariam muito finas e os nomes se sobreporiam mesmo sendo horizontais.

#### `figsize=(10, 6)`

A altura é 6 (em vez de 5 como nas outras questões) para acomodar 15 barras horizontais com nomes legíveis. Com `figsize=(10, 5)`, as barras ficariam comprimidas.
