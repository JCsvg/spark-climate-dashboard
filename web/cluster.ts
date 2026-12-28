// Reprodução da execução medida por src/medir_cluster.sh (web/cluster.json).
export {};

type Tarefa = [worker: number, particao: number, inicio: number, fim: number];
type Rodada = { total: number; etapas: Tarefa[][]; co2: Tarefa[]; repeticoes: number[] };
type Dados = {
  medido: string;
  maquina: { cpu: string; fisicos: number; logicos: number };
  entradas: [number, number];
  resultado: [number, number, number][];
  rodadas: Record<string, Rodada>;
};

const $ = (id: string) => document.getElementById(id)!;
const ETAPAS = ["Filtrar e agrupar", "Juntar (shuffle)", "Somar por ano"];
const virgula = (n: number, casas = 1) =>
  n.toLocaleString("pt-BR", { minimumFractionDigits: casas, maximumFractionDigits: casas });
const segundos = (ms: number) => virgula(ms / 1000) + " s";
const nome = (w: number) => w + (w > 1 ? " workers" : " worker");

function init(d: Dados) {
  let w = 3,
    agora = 0,
    quadro = 0;
  // a rodada com 1 worker leva 12 s na tela; as outras seguem a mesma escala
  const escala = d.rodadas["1"].total / 12000;
  const botoes = Array.from(document.querySelectorAll<HTMLButtonElement>("[data-w]"));
  const linhas = d.resultado.filter((_, i) => i % 6 === 0 || i === d.resultado.length - 1);
  $("n1").textContent = d.entradas[0].toLocaleString("pt-BR");
  $("n2").textContent = d.entradas[1].toLocaleString("pt-BR");
  // duração média das tarefas de leitura na execução mediana
  const leitura = (n: number) => {
    const tarefas = d.rodadas[n].etapas[0];
    return segundos(tarefas.reduce((soma, t) => soma + t[3] - t[2], 0) / tarefas.length);
  };
  const total = (n: number) => d.rodadas[n].total;
  const semGanho =
    d.maquina.fisicos === 2 && total(3) >= total(2) && total(4) >= total(2)
      ? "Com 3 e 4 workers o tempo não caiu abaixo do medido com 2. Uma explicação provável é que o computador só tem 2 núcleos físicos, " +
        "divididos a partir do terceiro worker, mas a medição não separa esse efeito de outros. "
      : "";
  $("nota").textContent =
    `O botão reproduz uma execução gravada, nada roda no seu navegador. Cada bloco é uma tarefa que o Spark executou em ${d.medido.split("-").reverse().join("/")}, ` +
    `no worker e na ordem registrados no log de eventos. Os workers eram contêineres de 1 núcleo no mesmo computador ` +
    `(${d.maquina.cpu}, ${d.maquina.fisicos} núcleos físicos e ${d.maquina.logicos} threads), com outros programas abertos e sem rede entre eles. ` +
    `Mediana de ${d.rodadas["1"].repeticoes.length} execuções: ` +
    Object.entries(d.rodadas)
      .map(([n, r]) => `${nome(+n)}, ${segundos(r.total)}`)
      .join("; ") +
    `. ${semGanho}Uma tarefa de leitura levou em média ${leitura(1)} com 1 worker e ${leitura(4)} com 4. ` +
    `A animação roda ${virgula(escala)} vezes mais rápido que a execução.`;

  function desenha() {
    const r = d.rodadas[w],
      fim = agora >= r.total;
    for (const b of botoes) b.ariaPressed = String(+b.dataset.w! === w);
    $("ws").innerHTML = Array.from({ length: w }, (_, i) => {
      const feitas = r.etapas.flat().filter((t) => t[0] === i && t[3] <= agora).length,
        todas = r.etapas.flat().filter((t) => t[0] === i).length;
      const colunas = r.etapas
        .map((tarefas, e) => {
          const blocos = tarefas
            .filter((t) => t[0] === i)
            .sort((a, b) => a[2] - b[2])
            .map(
              ([, p, ini, f]) =>
                `<i class="${f <= agora ? "on" : ini <= agora && agora > 0 ? "rodando" : ""}" title="partição ${p + 1}, ${segundos(f - ini)}"></i>`,
            )
            .join("");
          return `<div><span>${ETAPAS[e]}</span><div class="blocos">${blocos}</div></div>`;
        })
        .join("");
      return `<div class="worker"><h3><span>Worker ${i + 1}</span><span>${feitas} de ${todas} tarefas</span></h3><div class="estagios">${colunas}</div></div>`;
    }).join("");
    const quem = [...new Set(r.co2.map((t) => t[0] + 1))].sort((a, b) => a - b);
    $("lco2").textContent = r.co2.every((t) => t[3] <= agora)
      ? `Lido em ${r.co2.length} ${r.co2.length > 1 ? "tarefas" : "tarefa"}, ` +
        (quem.length > 1
          ? `nos workers ${quem.slice(0, -1).join(", ")} e ${quem.at(-1)}`
          : `no worker ${quem[0]}`)
      : "";
    // etapa mais adiantada com alguma tarefa em andamento ou concluída
    const etapa = r.etapas.reduce(
      (atual, tarefas, e) => (tarefas.some((t) => t[2] <= agora) ? e : atual),
      0,
    );
    $("cod")
      .querySelectorAll("span")
      .forEach((s, i) =>
        s.classList.toggle("agora", quadro > 0 && (etapa === 0 ? i < 2 : i === etapa + 1)),
      );
    $("res").innerHTML = linhas
      .map(
        ([a, t, c]) =>
          `<tr><td>${a}</td><td>${fim ? virgula(t, 2) : "..."}</td><td>${fim ? virgula(c) : "..."}</td></tr>`,
      )
      .join("");
    $("estado").textContent = fim
      ? `Terminou em ${segundos(r.total)} com ${nome(w)}.` +
        (w > 1 ? ` Com 1 worker foram ${segundos(d.rodadas["1"].total)}.` : "")
      : agora
        ? `${segundos(agora)} de ${segundos(r.total)}`
        : "Parado";
  }
  function para() {
    cancelAnimationFrame(quadro);
    quadro = 0;
  }
  function roda() {
    para();
    agora = 0;
    const total = d.rodadas[w].total;
    if (matchMedia("(prefers-reduced-motion: reduce)").matches) {
      agora = total;
      return desenha();
    }
    const comeco = performance.now();
    const passo = (t: number) => {
      agora = Math.min(total, Math.max(1, (t - comeco) * escala));
      quadro = agora < total ? requestAnimationFrame(passo) : 0;
      desenha();
    };
    quadro = requestAnimationFrame(passo);
  }
  $("rodar").onclick = roda;
  for (const b of botoes)
    b.onclick = () => {
      para();
      agora = 0;
      w = +b.dataset.w!;
      desenha();
    };
  desenha();
}

$("tema").onclick = () => {
  const raiz = document.documentElement;
  raiz.dataset.theme = raiz.dataset.theme === "dark" ? "light" : "dark";
  localStorage.setItem("clima:tema", raiz.dataset.theme);
  window.dispatchEvent(new Event("tema"));
};
fetch("cluster.json")
  .then((r) => r.json())
  .then(init)
  .catch(() => ($("estado").textContent = "Erro ao carregar a execução medida."));
