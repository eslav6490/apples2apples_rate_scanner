"use strict";

for (const form of document.querySelectorAll("form[data-confirm]")) {
  form.addEventListener("submit", (event) => {
    if (!window.confirm(form.dataset.confirm)) event.preventDefault();
  });
}

const canvas = document.querySelector("#rate-chart");
const dataScript = document.querySelector("#chart-data");
if (canvas && dataScript) {
  const series = JSON.parse(dataScript.textContent);
  const points = series.points.map((point) => ({
    time: Date.parse(String(point.observed_at).replace(" ", "T")),
    price: Number(point.price),
    legacy: point.legacy,
  })).filter((point) => Number.isFinite(point.time) && Number.isFinite(point.price))
    .sort((a, b) => a.time - b.time);
  const contract = series.contract == null ? null : Number(series.contract);
  const context = canvas.getContext("2d");
  const css = getComputedStyle(document.body);
  const colors = Object.fromEntries(["muted", "rule", "legacy", "contract", "accent"]
    .map((name) => [name, css.getPropertyValue("--" + name).trim()]));
  const dateLabel = new Intl.DateTimeFormat(undefined, {month: "short", day: "numeric", year: "2-digit"});
  let locatePoint;

  function drawChart() {
    if (!points.length || !context) return;
    const {width, height} = canvas.getBoundingClientRect();
    const pixelRatio = window.devicePixelRatio || 1;
    canvas.width = Math.round(width * pixelRatio);
    canvas.height = Math.round(height * pixelRatio);
    context.setTransform(pixelRatio, 0, 0, pixelRatio, 0, 0);
    context.font = "11px Segoe UI, Arial, sans-serif";

    const observed = points.map((point) => point.price);
    if (contract !== null && Number.isFinite(contract)) observed.push(contract);
    const minimum = Math.min(...observed), maximum = Math.max(...observed);
    const buffer = Math.max((maximum - minimum) * .1, minimum * .025, .0001);
    const range = Math.max(maximum - minimum + buffer * 2, .001);
    const first = points[0].time, last = points.at(-1).time;
    const start = 53, end = width - 12, top = 18, bottom = height - 24;
    const x = (time) => first === last ? (start + end) / 2 : start + (time - first) / (last - first) * (end - start);
    const y = (price) => bottom - (price - minimum + buffer) / range * (bottom - top);
    locatePoint = x;
    context.fillStyle = colors.muted;
    context.textAlign = "right";
    for (let tick = 0; tick <= 4; tick += 1) {
      const price = minimum - buffer + range * tick / 4;
      const vertical = y(price);
      drawLine(start, vertical, end, vertical, colors.rule, []);
      context.fillText(price.toFixed(4), start - 7, vertical + 3);
    }
    context.textAlign = "left";
    context.fillText(series.unit, 1, 10);
    const count = first === last ? 1 : (width > 500 ? 4 : 3);
    for (let tick = 0; tick < count; tick += 1) {
      const time = count === 1 ? first : first + (last - first) * tick / (count - 1);
      context.textAlign = count === 1 ? "center" : tick === 0 ? "left" : tick === count - 1 ? "right" : "center";
      context.fillText(dateLabel.format(time), x(time), height - 6);
    }
    if (contract !== null && Number.isFinite(contract)) {
      drawLine(start, y(contract), end, y(contract), colors.contract, [5, 4]);
    }
    let previous;
    for (const point of points) {
      const color = point.legacy ? colors.legacy : colors.accent;
      if (previous && previous.legacy === point.legacy) {
        drawLine(x(previous.time), y(previous.price), x(point.time), y(point.price), color, point.legacy ? [4, 4] : [], 1.65);
      }
      context.beginPath();
      context.arc(x(point.time), y(point.price), points.length < 5 ? 3 : 1.2, 0, Math.PI * 2);
      context.fillStyle = color;
      context.fill();
      previous = point;
    }
  }

  function drawLine(x0, y0, x1, y1, color, dash, weight = 1) {
    context.beginPath();
    context.strokeStyle = color;
    context.lineWidth = weight;
    context.setLineDash(dash);
    context.moveTo(x0, y0);
    context.lineTo(x1, y1);
    context.stroke();
  }

  canvas.addEventListener("pointermove", (event) => {
    if (!locatePoint) return;
    const left = canvas.getBoundingClientRect().left;
    const pointer = event.clientX - left;
    const point = points.reduce((nearest, candidate) =>
      Math.abs(locatePoint(candidate.time) - pointer) < Math.abs(locatePoint(nearest.time) - pointer) ? candidate : nearest);
    canvas.title = dateLabel.format(point.time) + " · " + point.price.toFixed(4) + " " + series.unit;
  });
  new ResizeObserver(drawChart).observe(canvas.parentElement);
  drawChart();
}
