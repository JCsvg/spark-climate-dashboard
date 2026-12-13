"""Gera o recorte anual do painel a partir das bases do notebook."""
import csv
import json
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "src/data"


def temperaturas():
    totais = defaultdict(float)
    contagens = defaultdict(int)
    with (DATA / "GlobalLandTemperaturesByCity.csv").open(encoding="utf-8-sig", newline="") as arquivo:
        linhas = csv.reader(arquivo)
        next(linhas)
        for data, valor, _, _, pais, *_ in linhas:
            if valor and "1970" <= data[:4] <= "2012":
                chave = (pais, int(data[:4]))
                totais[chave] += float(valor)
                contagens[chave] += 1
    return {chave: round(soma / contagens[chave], 2) for chave, soma in totais.items()}


def exportar():
    medias = temperaturas()
    series = defaultdict(list)
    with (DATA / "owid-co2-data.csv").open(encoding="utf-8-sig", newline="") as arquivo:
        for linha in csv.DictReader(arquivo):
            pais, ano = linha["country"], int(linha["year"])
            if (pais, ano) in medias and linha["iso_code"] and linha["co2"]:
                series[pais].append([ano, medias[pais, ano], float(linha["co2"])])
    if not series:
        raise ValueError("Nenhum país em comum nas duas bases.")
    for valores in series.values():
        valores.sort()
    (ROOT / "web/dados.json").write_text(json.dumps(series, ensure_ascii=False, sort_keys=True))
    print(len(series), "países,", sum(map(len, series.values())), "observações anuais")


if __name__ == "__main__":
    exportar()
