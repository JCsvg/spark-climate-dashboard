import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
const ler = (nome) =>
  JSON.parse(readFileSync(new URL(`../web/${nome}`, import.meta.url)));
const cluster = ler("cluster.json"),
  series = ler("dados.json");

test("cada etapa tem 32 partições distribuídas entre os workers da rodada", () => {
  for (const w of [1, 2, 3, 4]) {
    const r = cluster.rodadas[w];
    assert.equal(r.etapas.length, 3);
    for (const etapa of r.etapas) {
      assert.equal(new Set(etapa.map((t) => t[1])).size, 32);
      assert.ok(etapa.every(([id, , ini, fim]) => id < w && ini >= 0 && fim >= ini && fim <= r.total));
    }
    assert.equal(new Set(r.etapas.flat().map((t) => t[0])).size, w);
  }
});
test("o resultado do driver bate com as séries do painel", () => {
  assert.equal(cluster.resultado.length, 43);
  for (const [ano, temp, gt] of cluster.resultado) {
    const pontos = Object.values(series).flatMap((s) => s.filter((p) => p[0] === ano));
    const media = pontos.reduce((n, p) => n + p[1], 0) / pontos.length;
    const soma = pontos.reduce((n, p) => n + p[2], 0) / 1000;
    assert.ok(Math.abs(media - temp) <= 0.011, `${ano}: ${media} x ${temp}`);
    assert.ok(Math.abs(soma - gt) <= 0.051, `${ano}: ${soma} x ${gt}`);
  }
});
