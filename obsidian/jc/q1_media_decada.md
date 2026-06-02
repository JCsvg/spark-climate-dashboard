# Q1 — Temperatura Média Global por Década

**Pergunta:** Como a temperatura média global evoluiu a cada década desde 1900?

**Ideia:** agrupa todas as medições do mundo por décadas, calcula a média de cada uma e plota uma linha temporal para mostrar a tendência de aquecimento.

---

## Código comentado

```python
# Captura o tempo de início para medir duração da query
t0 = time.time()

# Filtra dados a partir de 1900 (antes disso, qualidade de medição é muito baixa)
# e cria a coluna Decade classificando cada ano na sua respectiva década
df_p1 = (
    df_temp_clean
    .filter(col("Year") >= 1900)
    .withColumn("Decade", floor(col("Year") / 10) * 10)  # 1957 → 1950, 2013 → 2010
)

res_p1 = (
    df_p1
    # Agrupa todas as linhas de uma mesma década (de cidades do mundo inteiro)
    .groupBy("Decade")
    # Calcula a temperatura média global da década, arredondada em 2 casas
    .agg(round(avg("AverageTemperature"), 2).alias("Media_Global_Temp"))
    # Ordena cronologicamente para o gráfico de linha fazer sentido
    .orderBy("Decade")
)

# Salva o CSV e retorna o DataFrame Pandas para o gráfico
df_g1 = salvar_csv(res_p1, "q1_media_decada.csv")

# Exibe as primeiras 5 linhas no output do notebook
res_p1.show(5)
print(f"Tempo de execução Q1: {time.time() - t0:.2f}s")


# ── Gráfico ──────────────────────────────────────────────────────────────────

# Cria figura (10x5 polegadas) e eixo separados — permite controle granular
fig, ax = plt.subplots(figsize=(10, 5))

sns.lineplot(
    ax=ax,
    data=df_g1,
    x="Decade",
    y="Media_Global_Temp",
    marker="o",       # círculo em cada ponto de dado para facilitar leitura
    color="firebrick", # vermelho escuro — evoca calor
    linewidth=2        # linha mais espessa que o padrão (1px)
)

ax.set_title("Q1 – Evolução da Temperatura Média Global por Década",
             fontweight="bold", fontsize=13)
ax.set_xlabel("Década")
ax.set_ylabel("Temperatura Média (°C)")

# Ajusta margens automaticamente para não cortar títulos ou labels
plt.tight_layout()

salvar_pdf(fig, "q1_media_decada.pdf")
```

---

## Saída gerada

```
+------+-----------------+
|Decade|Media_Global_Temp|
+------+-----------------+
|  1900|            17.35|
|  1910|             17.4|
|  1920|            17.55|
|  1930|            17.69|
|  1940|            17.77|
+------+-----------------+
Tempo de execução Q1: 34.78s
```

---

## Explicação detalhada

### `t0 = time.time()`

`time.time()` retorna o tempo atual em **segundos desde o Unix Epoch** (01/01/1970), como um número float. Por exemplo: `1717250000.432`.

No final da célula, `time.time() - t0` subtrai o tempo inicial do atual, dando os segundos decorridos. O `:.2f` na f-string formata com 2 casas decimais: `34.78s`.

Esse padrão aparece em todas as 8 questões para comparar a performance de cada query.

---

### `filter(col("Year") >= 1900)`

Remove registros anteriores a 1900. O dataset começa em 1750, mas os dados mais antigos têm problemas sérios:

- Menos cidades sendo monitoradas (cobertura geográfica muito menor)
- Instrumentos de medição primitivos (termômetros manuais sem calibração padronizada)
- Margens de erro muito altas (a coluna `AverageTemperatureUncertainty` é muito maior)

Incluir dados de 1750–1899 distorceria a análise de tendência — a média global pareceria mais fria no passado não porque o planeta era mais frio, mas porque havia menos medições e em regiões com temperaturas mais amenas.

---

### `.withColumn("Decade", floor(col("Year") / 10) * 10)`

Cria a coluna `Decade` que classifica cada ano na sua respectiva década. A expressão funciona como uma divisão inteira:

```
Year = 1957
  Passo 1: 1957 / 10 = 195.7        (divisão real)
  Passo 2: floor(195.7) = 195        (descarta a parte decimal)
  Passo 3: 195 * 10 = 1950           (resultado final)

Year = 1900
  1900 / 10 = 190.0
  floor(190.0) = 190
  190 * 10 = 1900                    → Decade = 1900

Year = 2009
  2009 / 10 = 200.9
  floor(200.9) = 200
  200 * 10 = 2000                    → Decade = 2000

Year = 2010
  2010 / 10 = 201.0
  floor(201.0) = 201
  201 * 10 = 2010                    → Decade = 2010
```

Todos os anos de 1900 a 1909 recebem `Decade = 1900`. De 1910 a 1919 recebem `Decade = 1910`. E assim por diante. É uma forma elegante de fazer o agrupamento sem precisar de condições `when().otherwise()`.

---

### `groupBy("Decade")`

Agrupa todas as linhas do DataFrame por `Decade`. Internamente, o Spark precisa redistribuir os dados entre os workers para que todas as linhas de uma mesma década fiquem no mesmo lugar — isso é o **shuffle** e é o motivo pelo qual Q1 foi a query mais lenta do projeto (34.78s).

**Por que Q1 é tão mais lenta que as outras?**

Ela é a única query que não tem filtro por país ou continente — processa **todos os dados do mundo inteiro** para calcular a temperatura global. O dataset tem ~8,6 milhões de linhas e o shuffle precisa mover todas elas entre os 4 workers (2 workers × 2 cores cada).

As outras queries (Q2, Q3, etc.) filtram apenas alguns países antes do `groupBy`, reduzindo drasticamente o volume de dados no shuffle.

---

### `agg(round(avg("AverageTemperature"), 2).alias("Media_Global_Temp"))`

#### `avg("AverageTemperature")`

Calcula a **média aritmética** de todos os valores de `AverageTemperature` dentro de cada grupo (cada década). Como o DataFrame não tem filtro de país, cada grupo contém medições de todas as cidades do mundo para aquela década — o resultado é a temperatura média global.

#### `round(..., 2)`

Arredonda o resultado para 2 casas decimais. Sem isso, o Spark retornaria a precisão máxima de ponto flutuante: `17.349823748...`. O resultado com 2 casas (`17.35`) é suficientemente preciso para análise climática e muito mais legível.

#### `.alias("Media_Global_Temp")`

Dá um nome legível à coluna resultante. Sem o alias, o nome automático seria `round(avg(AverageTemperature), 2)` — inutilizável como cabeçalho de CSV ou label de gráfico.

---

### `orderBy("Decade")`

Ordena o resultado por `Decade` em ordem crescente (padrão). Necessário para dois fins:

1. **CSV legível:** o arquivo `q1_media_decada.csv` fica ordenado cronologicamente
2. **Gráfico correto:** o `sns.lineplot` conecta os pontos na ordem em que aparecem no DataFrame. Sem ordenação, a linha poderia "voltar" no tempo e ficar ziguezagueando

---

### Resultado e interpretação

```
1900 → 17.35°C
1910 → 17.40°C  (+0.05)
1920 → 17.55°C  (+0.15)
1930 → 17.69°C  (+0.14)
1940 → 17.77°C  (+0.08)
```

A tendência de alta é a assinatura do **aquecimento global**: décadas mais recentes consistentemente mais quentes que décadas anteriores. A Q1 é a evidência mais direta e visualmente clara do projeto.

---

### `plt.subplots(figsize=(10, 5))`

Cria dois objetos separados:
- **`fig`** — a figura inteira, como uma folha de papel. Aqui tem 10 × 5 polegadas. É o objeto passado para `salvar_pdf()`.
- **`ax`** — o eixo de plotagem, a área onde linhas, pontos e barras são desenhados. É o objeto passado para `sns.lineplot(ax=ax, ...)`.

Trabalhar com `ax` explicitamente (em vez de usar `plt.plot()` direto) é a forma correta quando se usa múltiplos subplots ou quando se quer ter controle total sobre cada elemento da figura. O Seaborn sempre aceita o parâmetro `ax=` para plotar em um eixo específico.

---

### `sns.lineplot(ax=ax, data=df_g1, x="Decade", y="Media_Global_Temp", marker="o", color="firebrick", linewidth=2)`

#### `marker="o"`

Adiciona um marcador circular em cada ponto de dado. Sem o marcador, a linha é contínua mas não deixa claro onde estão os dados reais versus interpolação. Com `marker="o"`, fica visível que há um ponto por década.

#### `color="firebrick"`

Nome de cor CSS. `firebrick` é um vermelho escuro (`#B22222`). A escolha é semântica — vermelho evoca calor, adequado para um gráfico de temperatura que mostra tendência de aquecimento.

#### `linewidth=2`

O padrão do Seaborn é `linewidth=1`. Dobrar a espessura torna a linha mais visível, especialmente ao imprimir ou incluir em apresentações.

---

### `plt.tight_layout()`

Ajusta automaticamente as margens internas da figura para que nenhum elemento seja cortado. Sem ele:
- O título pode ficar parcialmente fora da área visível
- Os labels dos eixos X e Y podem encostar na borda e ser cortados no PDF

`tight_layout()` calcula o menor espaçamento necessário e aplica antes de renderizar.
