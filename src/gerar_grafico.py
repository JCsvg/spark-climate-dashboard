import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import os

print("Lendo os dados gerados pelo Spark...")

caminho_q1 = "docs/q1_media_decada.csv"
caminho_q6 = "docs/q6_co2_vs_temp.csv"
caminho_q7 = "docs/q7_aceleracao_termica.csv"

if not (os.path.exists(caminho_q1) and os.path.exists(caminho_q6) and os.path.exists(caminho_q7)):
    print(f"Erro: Não achei os arquivos! Verifique se a pasta 'docs' existe aqui: {os.getcwd()}")
    exit()

# Configurando o estilo dos gráficos
sns.set_theme(style="whitegrid")
fig, axes = plt.subplots(1, 3, figsize=(20, 6))

print("Gerando os gráficos...")

# Gráfico 1
df_g1 = pd.read_csv(caminho_q1)
sns.lineplot(ax=axes[0], data=df_g1, x="Decade", y="Media_Global_Temp", marker="o", color="firebrick", linewidth=2)
axes[0].set_title("Evolução da Temperatura Média Global", fontweight='bold', fontsize=14)
axes[0].set_xlabel("Década")
axes[0].set_ylabel("Temperatura Média (°C)")

# Gráfico 2
df_g2 = pd.read_csv(caminho_q6)
sns.scatterplot(ax=axes[1], data=df_g2, x="Global_CO2", y="Global_Temp", color="darkblue", s=100)
axes[1].set_title("Correlação: Emissões de CO2 vs Temp. Global", fontweight='bold', fontsize=14)
axes[1].set_xlabel("Média Global Anual CO2 (milhões de ton.)")
axes[1].set_ylabel("Temperatura Média (°C)")

# Gráfico 3
df_g3 = pd.read_csv(caminho_q7).head(10)
sns.barplot(ax=axes[2], data=df_g3, x="Country", y="Aceleracao", palette="Reds_r", hue="Country", legend=False)
axes[2].set_title("Top 10: Maior Aceleração Térmica", fontweight='bold', fontsize=14)
axes[2].set_xlabel("Países")
axes[2].set_ylabel("Aceleração (°C)")
axes[2].tick_params(axis='x', rotation=45)

plt.tight_layout()

caminho_imagem = "docs/dashboard_clima.png"
plt.savefig(caminho_imagem, dpi=300, bbox_inches='tight')

print(f"Pronto! A imagem em alta resolução foi salva com sucesso em: {caminho_imagem}")