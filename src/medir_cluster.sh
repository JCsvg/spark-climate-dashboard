#!/usr/bin/env bash
# Mede a pergunta 6 com 1 a 4 workers (1 núcleo cada) e grava web/cluster.json.
# Requer Docker e os dois CSVs em src/data/.
# As rodadas se alternam (1, 2, 3, 4 workers, e de novo) para que uma oscilação
# da máquina não caia sobre uma única quantidade de workers. Para medir em
# partes, repita com RODADAS=1, RODADAS=2... e o mesmo SAIDA. WORKERS escolhe
# as quantidades da parte; o web/cluster.json só é gravado quando há as quatro.
set -euo pipefail
RAIZ=$(cd "$(dirname "$0")/.." && pwd)
IMG=jc-spark-medir
REDE=jc-medir
RODADAS=${RODADAS:-"1 2 3"}
WORKERS=${WORKERS:-"1 2 3 4"}
if [[ -n ${SAIDA:-} ]]; then
  mkdir -p "$SAIDA"
  TEMPORARIO=
else
  SAIDA=$(mktemp -d)
  TEMPORARIO=$SAIDA
fi

limpar() {
  docker ps -aq --filter "name=^jc-medir-" | xargs -r docker rm -f >/dev/null
  docker network rm "$REDE" >/dev/null 2>&1 || true
}
trap 'limpar; [[ -z $TEMPORARIO ]] || rm -rf "$TEMPORARIO"' EXIT
limpar

docker build -q -t "$IMG" "$RAIZ/docker" >/dev/null
docker network create "$REDE" >/dev/null
MONTAR=(-v "$RAIZ/src:/app/src:ro" --network "$REDE")
classe() { echo "exec \$SPARK_HOME/bin/spark-class org.apache.spark.deploy.$1"; }
docker run -d --name jc-medir-master "${MONTAR[@]}" "$IMG" \
  bash -c "$(classe master.Master) --host jc-medir-master" >/dev/null

for r in $RODADAS; do
  for w in $WORKERS; do
    docker ps -aq --filter "name=^jc-medir-worker" | xargs -r docker rm -f >/dev/null
    for i in $(seq "$w"); do
      docker run -d --name "jc-medir-worker$i" --cpus 1 -e SPARK_WORKER_CORES=1 -e SPARK_WORKER_MEMORY=1g \
        "${MONTAR[@]}" "$IMG" bash -c "$(classe worker.Worker) spark://jc-medir-master:7077" >/dev/null
    done
    sleep 8
    docker run --rm --name jc-medir-driver "${MONTAR[@]}" "$IMG" \
      python /app/src/medir_cluster.py "$w" 2>"$SAIDA/erro.log" | tail -1 >"$SAIDA/$w-$r.json" ||
      { tail -30 "$SAIDA/erro.log"; exit 1; }
    echo "$w workers, rodada $r: $(python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['total'])" "$SAIDA/$w-$r.json") ms, carga $(cut -d' ' -f1 /proc/loadavg)"
  done
done

python3 - "$SAIDA" "$RAIZ/web/cluster.json" <<'PY'
import datetime, json, os, sys
from pathlib import Path

saida, destino = Path(sys.argv[1]), Path(sys.argv[2])
info = dict(l.rstrip("\n").split("\t", 1) for l in open("/proc/cpuinfo") if "\t" in l)
info = {chave: valor.split(":", 1)[1].strip() for chave, valor in info.items()}
maquina = {"cpu": info["model name"], "fisicos": int(info["cpu cores"]), "logicos": os.cpu_count()}
dados = {"medido": str(datetime.date.today()), "maquina": maquina, "rodadas": {}}
if not all(list(saida.glob(f"{w}-*.json")) for w in range(1, 5)):
    sys.exit(print("parte medida em", saida))
for w in range(1, 5):
    rodadas = sorted((json.loads(f.read_text()) for f in saida.glob(f"{w}-*.json")), key=lambda r: r["total"])
    mediana = rodadas[len(rodadas) // 2]
    dados["entradas"], dados["resultado"] = mediana.pop("entradas"), mediana.pop("resultado")
    mediana["repeticoes"] = [r["total"] for r in rodadas]
    dados["rodadas"][w] = mediana
destino.write_text(json.dumps(dados, separators=(",", ":")))
print("gravado", destino)
PY
