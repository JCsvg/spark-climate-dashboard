type Point = [number, number, number];
type Series = Record<string, Point[]>;
const [country, other, startYear, endYear] = Array.from(
  document.querySelectorAll("select"),
);
const cor = (nome: string) =>
  getComputedStyle(document.documentElement).getPropertyValue(nome).trim();
const format = (value: number) =>
  value.toLocaleString("pt-BR", { maximumFractionDigits: 2 });
function plot(
  canvas: HTMLCanvasElement,
  groups: Point[][],
  metric: number,
  start: number,
  end: number,
) {
  const w = canvas.clientWidth,
    h = canvas.clientHeight;
  const factor = window.devicePixelRatio;
  canvas.width = w * factor;
  canvas.height = h * factor;
  const ctx = canvas.getContext("2d")!;
  ctx.scale(factor, factor);
  const values = groups.flat().map((row) => row[metric]);
  if (!values.length) return;
  const min = metric === 2 ? 0 : Math.floor(Math.min(...values));
  const max = Math.max(min + 1, Math.ceil(Math.max(...values)));
  const x = (year: number) =>
    start === end ? w / 2 : 54 + ((year - start) / (end - start)) * (w - 75);
  const y = (value: number) => 12 + ((max - value) / (max - min)) * (h - 44);
  ctx.font = "13px 'IBM Plex Sans Condensed', sans-serif";
  ctx.fillStyle = cor("--meia");
  ctx.textAlign = "right";
  for (let i = 0; i <= 4; i++) {
    const value = min + ((max - min) * i) / 4;
    ctx.fillText(format(value), 46, y(value) + 4);
    ctx.fillRect(54, y(value), w - 70, 0.15);
  }
  ctx.textAlign = "center";
  const step = Math.max(
    1,
    Math.ceil((end - start) / Math.max(1, Math.floor(w / 72))),
  );
  for (let year = start; year <= end; year += step)
    ctx.fillText(String(year), x(year), h - 6);
  groups.forEach((points, i) => {
    ctx.strokeStyle = ctx.fillStyle = cor(i ? "--fogo" : "--agua");
    ctx.lineWidth = 2.5;
    let previous: Point | undefined;
    for (const point of points) {
      ctx.beginPath();
      ctx.arc(x(point[0]), y(point[metric]), 2.4, 0, 2 * Math.PI);
      ctx.fill();
      if (previous && previous[0] + 1 === point[0]) {
        ctx.beginPath();
        ctx.moveTo(x(previous[0]), y(previous[metric]));
        ctx.lineTo(x(point[0]), y(point[metric]));
        ctx.stroke();
      }
      previous = point;
    }
  });
}
function init(data: Series) {
  for (const key of Object.keys(data)) {
    country.add(new Option(key, key, key === "Brazil", key === "Brazil"));
    other.add(new Option(key, key, key === "Argentina", key === "Argentina"));
  }
  for (let year = 1970; year <= 2012; year++) {
    startYear.add(
      new Option(String(year), String(year), year === 1970, year === 1970),
    );
    endYear.add(
      new Option(String(year), String(year), year === 2012, year === 2012),
    );
  }
  function render() {
    const countries = [...new Set([country.value, other.value])];
    const start = +startYear.value,
      end = +endYear.value;
    const groups = countries.map((key) =>
      data[key].filter(([year]) => year >= start && year <= end),
    );
    const legend = document.getElementById("legend")!;
    legend.replaceChildren();
    countries.forEach((key, i) => {
      const label = document.createElement("b");
      label.textContent = key + (groups[i].length ? "" : " (sem dados)");
      label.style.borderColor = i ? "var(--fogo)" : "var(--agua)";
      legend.append(label);
    });
    document.getElementById("erro")!.textContent =
      start > end ? "O ano inicial deve ser anterior ou igual ao final." : "";
    document
      .querySelectorAll("canvas")
      .forEach((canvas, i) => plot(canvas, groups, i + 1, start, end));
    const head = document.querySelector<HTMLTableSectionElement>("#anos thead")!,
      body = document.querySelector<HTMLTableSectionElement>("#anos tbody")!;
    head.replaceChildren();
    body.replaceChildren();
    const heading = head.insertRow();
    for (const text of [
      "Ano",
      ...countries.flatMap((key) => [key + " (°C)", key + " (Mt CO₂)"]),
    ]) {
      const th = document.createElement("th");
      th.textContent = text;
      heading.append(th);
    }
    for (let year = end; year >= start; year--) {
      const row = body.insertRow();
      row.insertCell().textContent = String(year);
      for (const series of groups) {
        const entry = series.find((point) => point[0] === year);
        for (const i of [1, 2])
          row.insertCell().textContent = entry ? format(entry[i]) : "Sem dados";
      }
    }
  }
  const form = document.querySelector("form")!;
  form.onchange = render;
  form.onreset = () => requestAnimationFrame(render);
  window.addEventListener("resize", render);
  window.addEventListener("tema", render);
  document.fonts.ready.then(render);
  render();
}
fetch("dados.json")
  .then((r) => r.json())
  .then(init)
  .catch(
    () =>
      (document.getElementById("erro")!.textContent =
        "Erro ao carregar as séries."),
  );
