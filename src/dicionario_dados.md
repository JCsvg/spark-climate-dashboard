# Dicionário de Dados - Projeto Mudanças Climáticas (Spark)

### Artefato Final (Camada Ouro): `dados_ouro_clima_co2.parquet`
Este arquivo representa a base final consolidada (Join) após o processo de ETL. Ele cruza os dados climáticos globais limpos com as métricas anuais de emissão de carbono, servindo como fonte da verdade (Single Source of Truth) para as análises de correlação.

| Coluna | Tipo PySpark | Descrição Técnica e Regra de Negócio |
| :--- | :--- | :--- |
| **Country** | `StringType` | Nome do país padronizado. Regiões agregadas (como "World" ou "Europe") foram filtradas durante o processamento para evitar distorções nas métricas nacionais. |
| **Year** | `IntegerType` | Ano da medição. O recorte temporal agrupa os registros para permitir o cruzamento exato entre as duas bases de origem. |
| **AvgTemp** | `DoubleType` | Temperatura média anual global do país em graus Celsius. Este valor foi agregado após a exclusão rigorosa de registros nulos e anomalias de sensores (onde a margem de incerteza era superior a 1.5°C). |
| **co2** | `DoubleType` | Volume total anual de emissões de CO2 do país, medido em milhões de toneladas. Dado oriundo da base oficial do *Our World in Data*. |
