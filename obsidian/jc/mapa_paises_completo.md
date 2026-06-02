# Mapeamento Completo — Países → Continentes

Substitui o `mapa` simplificado da Q2 por todos os países presentes no dataset.
Os nomes estão exatamente como aparecem na coluna `Country` do CSV.

---

## Código para substituir na Q2

```python
mapa = spark.createDataFrame([

    # ── África (50 países) ───────────────────────────────────────────────────
    ("Algeria",                          "Africa"),
    ("Angola",                           "Africa"),
    ("Benin",                            "Africa"),
    ("Botswana",                         "Africa"),
    ("Burkina Faso",                     "Africa"),
    ("Burundi",                          "Africa"),
    ("Cameroon",                         "Africa"),
    ("Central African Republic",         "Africa"),
    ("Chad",                             "Africa"),
    ("Congo",                            "Africa"),
    ("Congo (Democratic Republic Of The)", "Africa"),
    ("Côte D'Ivoire",                    "Africa"),
    ("Djibouti",                         "Africa"),
    ("Egypt",                            "Africa"),
    ("Equatorial Guinea",                "Africa"),
    ("Eritrea",                          "Africa"),
    ("Ethiopia",                         "Africa"),
    ("Gabon",                            "Africa"),
    ("Gambia",                           "Africa"),
    ("Ghana",                            "Africa"),
    ("Guinea",                           "Africa"),
    ("Guinea Bissau",                    "Africa"),
    ("Kenya",                            "Africa"),
    ("Lesotho",                          "Africa"),
    ("Liberia",                          "Africa"),
    ("Libya",                            "Africa"),
    ("Madagascar",                       "Africa"),
    ("Malawi",                           "Africa"),
    ("Mali",                             "Africa"),
    ("Mauritania",                       "Africa"),
    ("Mauritius",                        "Africa"),
    ("Morocco",                          "Africa"),
    ("Mozambique",                       "Africa"),
    ("Namibia",                          "Africa"),
    ("Niger",                            "Africa"),
    ("Nigeria",                          "Africa"),
    ("Reunion",                          "Africa"),
    ("Rwanda",                           "Africa"),
    ("Senegal",                          "Africa"),
    ("Sierra Leone",                     "Africa"),
    ("Somalia",                          "Africa"),
    ("South Africa",                     "Africa"),
    ("Sudan",                            "Africa"),
    ("Swaziland",                        "Africa"),
    ("Tanzania",                         "Africa"),
    ("Togo",                             "Africa"),
    ("Tunisia",                          "Africa"),
    ("Uganda",                           "Africa"),
    ("Zambia",                           "Africa"),
    ("Zimbabwe",                         "Africa"),

    # ── Ásia (43 países) ────────────────────────────────────────────────────
    ("Afghanistan",                      "Asia"),
    ("Armenia",                          "Asia"),
    ("Azerbaijan",                       "Asia"),
    ("Bahrain",                          "Asia"),
    ("Bangladesh",                       "Asia"),
    ("Burma",                            "Asia"),
    ("Cambodia",                         "Asia"),
    ("China",                            "Asia"),
    ("Cyprus",                           "Asia"),
    ("Georgia",                          "Asia"),
    ("Hong Kong",                        "Asia"),
    ("India",                            "Asia"),
    ("Indonesia",                        "Asia"),
    ("Iran",                             "Asia"),
    ("Iraq",                             "Asia"),
    ("Israel",                           "Asia"),
    ("Japan",                            "Asia"),
    ("Jordan",                           "Asia"),
    ("Kazakhstan",                       "Asia"),
    ("Laos",                             "Asia"),
    ("Lebanon",                          "Asia"),
    ("Malaysia",                         "Asia"),
    ("Mongolia",                         "Asia"),
    ("Nepal",                            "Asia"),
    ("Oman",                             "Asia"),
    ("Pakistan",                         "Asia"),
    ("Philippines",                      "Asia"),
    ("Qatar",                            "Asia"),
    ("Saudi Arabia",                     "Asia"),
    ("Singapore",                        "Asia"),
    ("South Korea",                      "Asia"),
    ("Sri Lanka",                        "Asia"),
    ("Syria",                            "Asia"),
    ("Taiwan",                           "Asia"),
    ("Tajikistan",                       "Asia"),
    ("Thailand",                         "Asia"),
    ("Turkey",                           "Asia"),
    ("Turkmenistan",                     "Asia"),
    ("United Arab Emirates",             "Asia"),
    ("Uzbekistan",                       "Asia"),
    ("Vietnam",                          "Asia"),
    ("Yemen",                            "Asia"),

    # ── Europa (37 países) ──────────────────────────────────────────────────
    ("Albania",                          "Europe"),
    ("Austria",                          "Europe"),
    ("Belarus",                          "Europe"),
    ("Belgium",                          "Europe"),
    ("Bosnia And Herzegovina",           "Europe"),
    ("Bulgaria",                         "Europe"),
    ("Croatia",                          "Europe"),
    ("Czech Republic",                   "Europe"),
    ("Denmark",                          "Europe"),
    ("Estonia",                          "Europe"),
    ("Finland",                          "Europe"),
    ("France",                           "Europe"),
    ("Germany",                          "Europe"),
    ("Greece",                           "Europe"),
    ("Hungary",                          "Europe"),
    ("Iceland",                          "Europe"),
    ("Ireland",                          "Europe"),
    ("Italy",                            "Europe"),
    ("Latvia",                           "Europe"),
    ("Lithuania",                        "Europe"),
    ("Macedonia",                        "Europe"),
    ("Moldova",                          "Europe"),
    ("Montenegro",                       "Europe"),
    ("Netherlands",                      "Europe"),
    ("Norway",                           "Europe"),
    ("Poland",                           "Europe"),
    ("Portugal",                         "Europe"),
    ("Romania",                          "Europe"),
    ("Russia",                           "Europe"),
    ("Serbia",                           "Europe"),
    ("Slovakia",                         "Europe"),
    ("Slovenia",                         "Europe"),
    ("Spain",                            "Europe"),
    ("Sweden",                           "Europe"),
    ("Switzerland",                      "Europe"),
    ("Ukraine",                          "Europe"),
    ("United Kingdom",                   "Europe"),

    # ── América do Norte (15 países) ────────────────────────────────────────
    ("Bahamas",                          "North America"),
    ("Canada",                           "North America"),
    ("Costa Rica",                       "North America"),
    ("Cuba",                             "North America"),
    ("Dominican Republic",               "North America"),
    ("El Salvador",                      "North America"),
    ("Guatemala",                        "North America"),
    ("Haiti",                            "North America"),
    ("Honduras",                         "North America"),
    ("Jamaica",                          "North America"),
    ("Mexico",                           "North America"),
    ("Nicaragua",                        "North America"),
    ("Panama",                           "North America"),
    ("Puerto Rico",                      "North America"),
    ("United States",                    "North America"),

    # ── América do Sul (12 países) ──────────────────────────────────────────
    ("Argentina",                        "South America"),
    ("Bolivia",                          "South America"),
    ("Brazil",                           "South America"),
    ("Chile",                            "South America"),
    ("Colombia",                         "South America"),
    ("Ecuador",                          "South America"),
    ("Guyana",                           "South America"),
    ("Paraguay",                         "South America"),
    ("Peru",                             "South America"),
    ("Suriname",                         "South America"),
    ("Uruguay",                          "South America"),
    ("Venezuela",                        "South America"),

    # ── Oceania (3 países) ──────────────────────────────────────────────────
    ("Australia",                        "Oceania"),
    ("New Zealand",                      "Oceania"),
    ("Papua New Guinea",                 "Oceania"),

], ["Country", "Continent"])
```

---

## Diferença no resultado

Com o mapa original (1 país por continente), a Q2 analisava apenas:

| Continente | País usado |
|---|---|
| Africa | South Africa |
| Asia | China |
| Europe | France |
| North America | United States |
| South America | Brazil |
| Oceania | Australia |

Com o mapa completo, todos os 160 países do dataset participam da análise — o ranking de anos mais quentes por continente passa a refletir o clima real de toda a região, não de um único país representante.

---

## Observação sobre Russia

A Rússia foi classificada como **Europa** por convenção geopolítica (o país em si é transcontinental, mas a capital e o centro político ficam na parte europeia). Dependendo do critério adotado, poderia ser dividida entre Europa e Ásia — mas o dataset trata como um único país, então a escolha é necessariamente arbitrária.
