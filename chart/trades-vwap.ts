/**
 * Reads ../trades_vwap.ndjson (per-venue, per-bucket trade aggregates produced
 * by the `dot-trades` bin) and writes a self-contained trades-vwap.html chart
 * comparing, for one venue, the two oracle price estimators over time:
 *
 *     VWAP (by size) = Σ(price × size) / Σ(size)     vs     median trade price
 *
 * Chart 1 plots both as USD lines (plus the size-weighted median, hidden by
 * default). Chart 2 plots their gap in basis points: (vwap / median − 1) ×
 * 10_000 — i.e. how far a size-weighted oracle is pulled away from the
 * manipulation-resistant median.
 *
 * Usage:  node chart/trades-vwap.ts [--venue Binance] [--input <file>]
 *                                   [--out <file>] [--max-points 6000]
 * Output: chart/trades-vwap.html
 */
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));

// --- args ------------------------------------------------------------------
const argv = process.argv.slice(2);
const argVal = (flag: string): string | undefined => {
  const i = argv.indexOf(flag);
  if (i >= 0 && i + 1 < argv.length) return argv[i + 1];
  const pref = argv.find((a) => a.startsWith(flag + "="));
  return pref?.slice(flag.length + 1);
};
const venue = argVal("--venue") ?? "Binance";
const inputPath = argVal("--input") ?? join(here, "..", "trades_vwap.ndjson");
const outputPath = argVal("--out") ?? join(here, "trades-vwap.html");
const maxPoints = Number(argVal("--max-points") ?? 6000);

// --- types -----------------------------------------------------------------
type Agg = { vwap: number; median: number; wmedian: number; volume: number; count: number };
type Row = { ts: number } & Record<string, Agg>;

const rows: Row[] = readFileSync(inputPath, "utf8")
  .split("\n")
  .filter((l) => l.trim().length > 0)
  .map((l) => JSON.parse(l) as Row)
  .sort((a, b) => a.ts - b.ts);
if (rows.length === 0) throw new Error(`no data in ${inputPath}`);

const venues = [...new Set(rows.flatMap((r) => Object.keys(r).filter((k) => k !== "ts")))];
if (!venues.includes(venue)) {
  throw new Error(`venue "${venue}" not in data — available: ${venues.join(", ")}`);
}

// Pull out only the rows this venue covers, keeping the aggregates we chart.
type Pt = { ts: number; vwap: number; median: number; wmedian: number; volume: number };
const series: Pt[] = [];
for (const r of rows) {
  const a = r[venue];
  if (!a || typeof a.vwap !== "number" || typeof a.median !== "number") continue;
  series.push({ ts: r.ts, vwap: a.vwap, median: a.median, wmedian: a.wmedian, volume: a.volume });
}
if (series.length === 0) throw new Error(`venue "${venue}" has no usable rows`);

// --- headline stats over the FULL series (before any downsampling) ---------
const median = (xs: number[]): number => {
  const s = [...xs].sort((a, b) => a - b);
  const n = s.length;
  return n % 2 ? s[n >> 1] : (s[(n >> 1) - 1] + s[n >> 1]) / 2;
};
const bpsVsMedian = series
  .filter((p) => p.median > 0)
  .map((p) => Math.abs((p.vwap / p.median - 1) * 10_000));
const bpsVsWmedian = series
  .filter((p) => p.wmedian > 0)
  .map((p) => Math.abs((p.vwap / p.wmedian - 1) * 10_000));
const mean = (xs: number[]) => (xs.length ? xs.reduce((s, v) => s + v, 0) / xs.length : 0);
const meanAbsMed = mean(bpsVsMedian);
const medAbsMed = bpsVsMedian.length ? median(bpsVsMedian) : 0;
const maxAbsMed = bpsVsMedian.reduce((m, v) => Math.max(m, v), 0);
const meanAbsWmed = mean(bpsVsWmedian);
const fmt = (n: number) => n.toFixed(3);

// --- downsample for the browser --------------------------------------------
// A year of 1m buckets is ~525k points; embedding them raw makes a multi-MB
// page that no browser enjoys. Collapse consecutive rows into ~maxPoints
// volume-weighted chunks (a faithful summary of the same series).
const chunkSize = Math.max(1, Math.ceil(series.length / maxPoints));
const wavg = (chunk: Pt[], pick: (p: Pt) => number) => {
  let num = 0, den = 0;
  for (const p of chunk) {
    const w = p.volume > 0 ? p.volume : 1;
    num += pick(p) * w;
    den += w;
  }
  return den > 0 ? num / den : pick(chunk[0]);
};
const ds: Pt[] = [];
for (let i = 0; i < series.length; i += chunkSize) {
  const chunk = series.slice(i, i + chunkSize);
  ds.push({
    ts: chunk[0].ts,
    vwap: wavg(chunk, (p) => p.vwap),
    median: wavg(chunk, (p) => p.median),
    wmedian: wavg(chunk, (p) => p.wmedian),
    volume: chunk.reduce((s, p) => s + p.volume, 0),
  });
}

const labels = ds.map((p) =>
  new Date(p.ts * 1000).toLocaleString("en-GB", {
    timeZone: "UTC",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }),
);
const vwapData = ds.map((p) => p.vwap);
const medianData = ds.map((p) => p.median);
const wmedianData = ds.map((p) => p.wmedian);
const spreadMedData = ds.map((p) => (p.median > 0 ? (p.vwap / p.median - 1) * 10_000 : null));
const spreadWmedData = ds.map((p) => (p.wmedian > 0 ? (p.vwap / p.wmedian - 1) * 10_000 : null));

const line = (label: string, data: (number | null)[], color: string, extra: object = {}) => ({
  label,
  data,
  borderColor: color,
  backgroundColor: color,
  borderWidth: 1.5,
  pointRadius: 0,
  tension: 0.1,
  spanGaps: false,
  ...extra,
});

const priceDatasets = [
  line(`VWAP (by size)`, vwapData, "#4363d8"),
  line(`median`, medianData, "#3cb44b"),
  line(`size-weighted median`, wmedianData, "#f58231", { borderDash: [5, 4], hidden: true }),
];
const spreadDatasets = [
  line(`vwap − median (bps)`, spreadMedData, "#e6194b"),
  line(`vwap − wmedian (bps)`, spreadWmedData, "#f58231", { borderDash: [5, 4], hidden: true }),
];

const dateLabel = new Date(series[0].ts * 1000).toLocaleDateString("en-CA", { timeZone: "UTC" });
const dateLabelEnd = new Date(series[series.length - 1].ts * 1000).toLocaleDateString("en-CA", { timeZone: "UTC" });
const range = dateLabel === dateLabelEnd ? dateLabel : `${dateLabel} → ${dateLabelEnd}`;
const dsNote = chunkSize > 1 ? ` · downsampled ${series.length}→${ds.length} (×${chunkSize})` : "";

const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>${venue} trades — VWAP (by size) vs median</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<script src="https://cdn.jsdelivr.net/npm/hammerjs@2"></script>
<script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-zoom@2"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 2rem; background: #fafafa; color: #222; }
  h1 { font-size: 1.3rem; margin-bottom: 0.2rem; }
  h2 { font-size: 1rem; margin: 1.5rem 0 0.3rem; }
  .meta { color: #666; font-size: 0.85rem; }
  .hint { color: #888; font-size: 0.8rem; margin: 0 0 0.5rem; }
  .chart-head { display: flex; align-items: baseline; gap: 0.75rem; }
  .chart-head button { font: inherit; font-size: 0.8rem; padding: 0.2rem 0.6rem;
    border: 1px solid #ccc; background: #fff; border-radius: 4px; cursor: pointer; }
  .chart-head button:hover { background: #f0f0f0; }
  .chart-wrap { background: #fff; border: 1px solid #e0e0e0; border-radius: 8px; padding: 1rem; height: 420px; }
  code { background: #eee; padding: 0 0.3rem; border-radius: 3px; }
</style>
</head>
<body>
  <h1>${venue} trades — VWAP (by size) vs median</h1>
  <p class="meta">${series.length} buckets · ${range}${dsNote} · |vwap − median| — <b>mean</b> ${fmt(meanAbsMed)} bps · <b>median</b> ${fmt(medAbsMed)} bps · <b>max</b> ${fmt(maxAbsMed)} bps · |vwap − wmedian| mean ${fmt(meanAbsWmed)} bps</p>
  <p class="hint"><b>VWAP (by size)</b> = Σ(price × size) / Σ(size) per bucket · <b>median</b> = middle trade price · a size-weighted oracle follows VWAP and can be pulled by one large trade; the median resists that · scroll = zoom · drag = pan · double-click = reset</p>

  <h2>Price</h2>
  <div class="chart-head"><button onclick="priceChart.resetZoom()">Reset zoom</button></div>
  <div class="chart-wrap"><canvas id="price"></canvas></div>

  <h2>Spread (vwap − median) in basis points</h2>
  <p class="hint"><b>bps</b> = 1/100th of a percent (100 bps = 1%). Positive ⇒ size-weighted price sits above the median.</p>
  <div class="chart-head"><button onclick="spreadChart.resetZoom()">Reset zoom</button></div>
  <div class="chart-wrap"><canvas id="spread"></canvas></div>
<script>
const labels = ${JSON.stringify(labels)};
const priceDatasets = ${JSON.stringify(priceDatasets)};
const spreadDatasets = ${JSON.stringify(spreadDatasets)};

const zoom = {
  pan: { enabled: true, mode: "x" },
  zoom: { wheel: { enabled: true }, pinch: { enabled: true }, mode: "x" },
  limits: { x: { minRange: 5 } },
};

const priceChart = new Chart(document.getElementById("price"), {
  type: "line",
  data: { labels, datasets: priceDatasets },
  options: {
    responsive: true,
    maintainAspectRatio: false,
    interaction: { mode: "nearest", intersect: false },
    scales: {
      x: { type: "category", ticks: { maxTicksLimit: 12, autoSkip: true } },
      y: { position: "left", title: { display: true, text: "USD" } },
    },
    plugins: {
      legend: { position: "top" },
      tooltip: { callbacks: { label: (ctx) => ctx.dataset.label + ": " + (ctx.parsed.y?.toFixed(5) ?? "—") + " USD" } },
      zoom,
    },
  },
});

const spreadChart = new Chart(document.getElementById("spread"), {
  type: "line",
  data: { labels, datasets: spreadDatasets },
  options: {
    responsive: true,
    maintainAspectRatio: false,
    interaction: { mode: "nearest", intersect: false },
    scales: {
      x: { type: "category", ticks: { maxTicksLimit: 12, autoSkip: true } },
      y: { position: "left", title: { display: true, text: "bps" } },
    },
    plugins: {
      legend: { position: "top" },
      tooltip: {
        callbacks: {
          label: (ctx) => {
            const v = ctx.parsed.y;
            if (v === null || v === undefined) return ctx.dataset.label;
            return ctx.dataset.label + ": " + v.toFixed(3) + " bps (" + (v / 100).toFixed(4) + "%)";
          },
        },
      },
      zoom,
    },
  },
});
document.getElementById("price").addEventListener("dblclick", () => priceChart.resetZoom());
document.getElementById("spread").addEventListener("dblclick", () => spreadChart.resetZoom());
</script>
</body>
</html>`;

writeFileSync(outputPath, html);
console.log(
  `Wrote ${outputPath} (${venue}: ${series.length} buckets · |vwap − median| mean ${fmt(meanAbsMed)} bps, median ${fmt(medAbsMed)} bps, max ${fmt(maxAbsMed)} bps)`,
);
