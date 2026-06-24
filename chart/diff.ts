/**
 * Reads ../results.ndjson (spot prices per exchange) and ../vwap.ndjson (24h
 * VWAP + quote volume per exchange) and writes a single self-contained
 * diff.html chart of:
 *
 *     simple_mean(spot_i)  −  Σ(spot_i × vol_i) / Σ(vol_i)
 *
 * Plotted in both USD and basis points of the VWAP-weighted price. A positive
 * value means the unweighted mean sits above the liquidity-weighted price.
 *
 * Usage:  node chart/diff.ts
 * Output: chart/diff.html
 */
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const resultsPath = join(here, "..", "results.ndjson");
const vwapPath = join(here, "..", "vwap.ndjson");
const outputPath = join(here, "diff.html");

type Row = { ts: number } & Record<string, number>;
type VwapSample = { vwap: number; volume: number };
type VwapRow = { ts: number } & Record<string, VwapSample>;

const rows: Row[] = readFileSync(resultsPath, "utf8")
  .split("\n")
  .filter((l) => l.trim().length > 0)
  .map((l) => JSON.parse(l) as Row)
  .sort((a, b) => a.ts - b.ts);
if (rows.length === 0) throw new Error("no data in results.ndjson");

if (!existsSync(vwapPath)) throw new Error("vwap.ndjson missing");
const vwapRows: VwapRow[] = readFileSync(vwapPath, "utf8")
  .split("\n")
  .filter((l) => l.trim().length > 0)
  .map((l) => JSON.parse(l) as VwapRow)
  .sort((a, b) => a.ts - b.ts);
if (vwapRows.length === 0) throw new Error("no data in vwap.ndjson");

const exchanges = Object.keys(rows[0]).filter((k) => k !== "ts");

// Median of the live venue prices: the standard manipulation-resistant oracle
// estimator (an attacker must move >half the venues to move it).
const median = (xs: number[]): number => {
  const s = [...xs].sort((a, b) => a - b);
  const n = s.length;
  const mid = n >> 1;
  return n % 2 ? s[mid] : (s[mid - 1] + s[mid]) / 2;
};

// Trimmed mean: drop the single highest and lowest venue, average the rest
// (kills one flash-crashed/pumped venue per tick). Falls back to the plain
// mean when there are too few live venues to trim.
const trimmedMean = (xs: number[]): number => {
  if (xs.length < 4) return xs.reduce((s, v) => s + v, 0) / xs.length;
  const mid = [...xs].sort((a, b) => a - b).slice(1, -1);
  return mid.reduce((s, v) => s + v, 0) / mid.length;
};

// Latest vwap row at or before ts; -1 if none.
const vwapTs = vwapRows.map((r) => r.ts);
const latestVwapIdx = (ts: number) => {
  if (vwapTs[0] > ts) return -1;
  let lo = 0, hi = vwapTs.length - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (vwapTs[mid] <= ts) lo = mid;
    else hi = mid - 1;
  }
  return lo;
};

const labels: string[] = [];
const diffUsd: (number | null)[] = [];
const diffBps: (number | null)[] = [];
const diffBpsMedian: (number | null)[] = [];
const diffBpsTrimmed: (number | null)[] = [];

let sumAbsBps = 0, countBps = 0, maxAbsBps = 0;
let sumAbsMed = 0, sumAbsTrim = 0;

for (const r of rows) {
  labels.push(
    new Date(r.ts * 1000).toLocaleString("en-GB", {
      timeZone: "UTC",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
    }),
  );

  const spots = exchanges
    .map((e) => r[e])
    .filter((v): v is number => typeof v === "number");
  const mean = spots.length > 0 ? spots.reduce((s, v) => s + v, 0) / spots.length : null;

  const vi = latestVwapIdx(r.ts);
  if (mean === null || vi < 0) {
    diffUsd.push(null); diffBps.push(null);
    diffBpsMedian.push(null); diffBpsTrimmed.push(null);
    continue;
  }
  const vr = vwapRows[vi];
  let num = 0, den = 0;
  for (const e of exchanges) {
    const s = vr[e];
    if (typeof r[e] !== "number") continue;
    if (!s || typeof s.volume !== "number" || s.volume <= 0) continue;
    num += r[e] * s.volume;
    den += s.volume;
  }
  if (den === 0) {
    diffUsd.push(null); diffBps.push(null);
    diffBpsMedian.push(null); diffBpsTrimmed.push(null);
    continue;
  }
  const vwapPrice = num / den;
  // Each estimator measured against the same VWAP, in bps of VWAP, from the
  // identical live-venue set — only the aggregation rule differs.
  const toBps = (agg: number) => ((agg - vwapPrice) / vwapPrice) * 10_000;

  const d = mean - vwapPrice;
  diffUsd.push(d);
  const bps = toBps(mean);
  diffBps.push(bps);
  sumAbsBps += Math.abs(bps);
  if (Math.abs(bps) > maxAbsBps) maxAbsBps = Math.abs(bps);

  const medBps = toBps(median(spots));
  diffBpsMedian.push(medBps);
  sumAbsMed += Math.abs(medBps);

  const trimBps = toBps(trimmedMean(spots));
  diffBpsTrimmed.push(trimBps);
  sumAbsTrim += Math.abs(trimBps);

  countBps++;
}

const meanAbsBps = countBps > 0 ? sumAbsBps / countBps : 0;
const meanAbsMed = countBps > 0 ? sumAbsMed / countBps : 0;
const meanAbsTrim = countBps > 0 ? sumAbsTrim / countBps : 0;
const fmt = (n: number) => n.toFixed(3);

const usdDataset = {
  label: "mean − vwap (USD)",
  data: diffUsd,
  borderColor: "#4363d8",
  backgroundColor: "#4363d8",
  borderWidth: 1.5,
  pointRadius: 0,
  tension: 0.1,
  yAxisID: "yUsd",
  spanGaps: false,
};
const bpsDataset = {
  label: "mean − vwap (bps)",
  data: diffBps,
  borderColor: "#e6194b",
  backgroundColor: "#e6194b",
  borderWidth: 1.5,
  pointRadius: 0,
  tension: 0.1,
  yAxisID: "yBps",
  spanGaps: false,
};
const medianBpsDataset = {
  label: "median − vwap (bps)",
  data: diffBpsMedian,
  borderColor: "#3cb44b",
  backgroundColor: "#3cb44b",
  borderWidth: 1.5,
  pointRadius: 0,
  tension: 0.1,
  yAxisID: "yBps",
  spanGaps: false,
};
const trimmedBpsDataset = {
  label: "trimmed mean − vwap (bps)",
  data: diffBpsTrimmed,
  borderColor: "#f58231",
  backgroundColor: "#f58231",
  borderWidth: 1.5,
  pointRadius: 0,
  tension: 0.1,
  yAxisID: "yBps",
  spanGaps: false,
};

const dateLabel = new Date(rows[0].ts * 1000).toLocaleDateString("en-CA", { timeZone: "UTC" });
const dateLabelEnd = new Date(rows[rows.length - 1].ts * 1000).toLocaleDateString("en-CA", { timeZone: "UTC" });
const range = dateLabel === dateLabelEnd ? dateLabel : `${dateLabel} → ${dateLabelEnd}`;

const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Spot aggregators vs VWAP-weighted price</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<script src="https://cdn.jsdelivr.net/npm/hammerjs@2"></script>
<script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-zoom@2"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 2rem; background: #fafafa; color: #222; }
  h1 { font-size: 1.3rem; }
  .meta { color: #666; font-size: 0.85rem; }
  .hint { color: #888; font-size: 0.8rem; margin: 0 0 0.5rem; }
  .chart-head { display: flex; align-items: baseline; gap: 0.75rem; }
  .chart-head button { font: inherit; font-size: 0.8rem; padding: 0.2rem 0.6rem;
    border: 1px solid #ccc; background: #fff; border-radius: 4px; cursor: pointer; }
  .chart-head button:hover { background: #f0f0f0; }
  .chart-wrap { background: #fff; border: 1px solid #e0e0e0; border-radius: 8px; padding: 1rem; height: 520px; }
  code { background: #eee; padding: 0 0.3rem; border-radius: 3px; }
</style>
</head>
<body>
  <h1>Spot aggregators − VWAP-weighted price</h1>
  <p class="meta">${rows.length} samples · ${exchanges.length} exchanges · ${range} · mean |Δ| vs VWAP — <b>mean</b> ${fmt(meanAbsBps)} bps · <b>median</b> ${fmt(meanAbsMed)} bps · <b>trimmed</b> ${fmt(meanAbsTrim)} bps</p>
  <p class="hint"><code>Δ = aggregator(spot_i) − Σ(spot_i × vol_i) / Σ(vol_i)</code>, in bps of VWAP · <b>mean</b> = simple average · <b>median</b> = middle venue · <b>trimmed</b> = mean after dropping the highest &amp; lowest venue · negative ⇒ aggregator below liquidity-weighted price · scroll = zoom · drag = pan · double-click = reset</p>
  <p class="hint"><b>bps</b> = basis points = 1/100th of a percent of the VWAP-weighted price (100 bps = 1% = 0.01×price; 1 bps = 0.01%). Hover a point to see the percent equivalent.</p>
  <div class="chart-head">
    <button onclick="diffChart.resetZoom()">Reset zoom</button>
  </div>
  <div class="chart-wrap"><canvas id="diff"></canvas></div>
<script>
const labels = ${JSON.stringify(labels)};
const usdDataset = ${JSON.stringify(usdDataset)};
const bpsDataset = ${JSON.stringify(bpsDataset)};
const medianBpsDataset = ${JSON.stringify(medianBpsDataset)};
const trimmedBpsDataset = ${JSON.stringify(trimmedBpsDataset)};

const diffChart = new Chart(document.getElementById("diff"), {
  type: "line",
  data: { labels, datasets: [usdDataset, bpsDataset, medianBpsDataset, trimmedBpsDataset] },
  options: {
    responsive: true,
    maintainAspectRatio: false,
    interaction: { mode: "nearest", intersect: false },
    scales: {
      x: { type: "category", ticks: { maxTicksLimit: 12, autoSkip: true } },
      yUsd: { position: "left", title: { display: true, text: "USD" } },
      yBps: { position: "right", title: { display: true, text: "bps" }, grid: { drawOnChartArea: false } },
    },
    plugins: {
      legend: { position: "top" },
      tooltip: {
        callbacks: {
          label: (ctx) => {
            const v = ctx.parsed.y;
            if (v === null || v === undefined) return ctx.dataset.label;
            if (ctx.dataset.yAxisID === "yBps") {
              return ctx.dataset.label + ": " + v.toFixed(3) + " bps (" + (v / 100).toFixed(4) + "%)";
            }
            return ctx.dataset.label + ": " + v.toFixed(5) + " USD";
          },
        },
      },
      zoom: {
        pan: { enabled: true, mode: "x" },
        zoom: { wheel: { enabled: true }, pinch: { enabled: true }, mode: "x" },
        limits: { x: { minRange: 5 } },
      },
    },
  },
});
document.getElementById("diff").addEventListener("dblclick", () => diffChart.resetZoom());
</script>
</body>
</html>`;

writeFileSync(outputPath, html);
console.log(
  `Wrote ${outputPath} (${rows.length} samples · mean |Δ| vs VWAP — mean ${fmt(meanAbsBps)} bps, median ${fmt(meanAbsMed)} bps, trimmed ${fmt(meanAbsTrim)} bps)`,
);
