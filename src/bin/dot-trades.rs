//! Backfill a year (or any window) of executed DOT trades across six exchanges
//! and reduce them to per-bucket price estimators, so an oracle's size-weighted
//! mean (VWAP) can be compared against a manipulation-resistant median.
//!
//! For every `--bucket` slot (default 1m) and every venue we keep only the
//! aggregate — never the raw trades:
//!   * `vwap`    = Σ(price·size) / Σ(size)   — the size-weighted mean ("by size")
//!   * `median`  = plain median of trade prices in the slot
//!   * `wmedian` = size-weighted median (price where cumulative size crosses half)
//!   * `volume`  = Σ(size) (base units), `count` = number of trades
//!
//! Output is one NDJSON row per slot, nested per venue (same shape as
//! `vwap.ndjson`), consumed by `chart/trades-vwap.ts`:
//!   {"ts":1717981500,"Binance":{"vwap":7.12,"median":7.11,...},"OKX":{...}}
//!
//! Coverage reality: only Binance exposes a full year of trades (via its public
//! bulk dumps at data.binance.vision). OKX/Coinbase reach back partially over
//! REST (bounded by `--max-pages`); Bybit/KuCoin/Crypto.com expose only a recent
//! snapshot, so they fill only the most recent slots. The run logs the coverage
//! each venue actually achieved.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, IsTerminal};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use serde::Deserialize;

use dot_price::{get_json, open_sink, parse_price, unix_secs, write_line, USER_AGENT};

/// Per-call pacing for the paginating REST venues (Coinbase, OKX).
const PER_CALL_DELAY_MS: u64 = 250;
/// Attempts before giving up on a single request.
const RETRY_ATTEMPTS: u32 = 4;
/// Generous client timeout: monthly Binance dumps can be tens of MB.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(180);

/// JSON keys / display names, in output order. Same venue set as dot-divergence.
const EXCHANGES: &[&str] = &[
    "Binance",
    "OKX",
    "Coinbase",
    "Bybit",
    "KuCoin",
    "Crypto.com",
];

// ---------------------------------------------------------------------------
// Per-slot aggregate
// ---------------------------------------------------------------------------

/// The reduced unit we keep per (venue, slot). Raw trades are discarded once a
/// slot is finalized, so memory stays bounded regardless of window length.
#[derive(Clone, Copy)]
struct Agg {
    count: u64,
    volume: f64,
    vwap: f64,
    median: f64,
    wmedian: f64,
}

impl Agg {
    /// Reduce one slot's `(price, size)` trades. Sorts `trades` in place by
    /// price (shared by both the plain and the size-weighted median).
    fn from_trades(trades: &mut [(f64, f64)]) -> Agg {
        let count = trades.len() as u64;
        let volume: f64 = trades.iter().map(|t| t.1).sum();
        let pq: f64 = trades.iter().map(|t| t.0 * t.1).sum();
        let vwap = if volume > 0.0 { pq / volume } else { 0.0 };

        trades.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(Ordering::Equal));
        let n = trades.len();
        let median = if n == 0 {
            0.0
        } else if n % 2 == 1 {
            trades[n / 2].0
        } else {
            (trades[n / 2 - 1].0 + trades[n / 2].0) / 2.0
        };

        // Size-weighted median: the price at which cumulative size first reaches
        // half the slot's volume.
        let half = volume / 2.0;
        let mut cum = 0.0;
        let mut wmedian = if n > 0 { trades[n - 1].0 } else { 0.0 };
        for t in trades.iter() {
            cum += t.1;
            if cum >= half {
                wmedian = t.0;
                break;
            }
        }

        Agg {
            count,
            volume,
            vwap,
            median,
            wmedian,
        }
    }

    fn to_json(self) -> serde_json::Value {
        serde_json::json!({
            "vwap": self.vwap,
            "median": self.median,
            "wmedian": self.wmedian,
            "volume": self.volume,
            "count": self.count,
        })
    }
}

/// Group out-of-order or all-at-once trades `(ts_sec, price, size)` into slots.
/// Used by the REST venues; Binance streams into `SlotAcc` instead.
fn bucketize(trades: Vec<(u64, f64, f64)>, bucket: u64) -> BTreeMap<u64, Agg> {
    let mut groups: BTreeMap<u64, Vec<(f64, f64)>> = BTreeMap::new();
    for (ts, p, s) in trades {
        groups.entry(ts - ts % bucket).or_default().push((p, s));
    }
    groups
        .into_iter()
        .map(|(slot, mut v)| (slot, Agg::from_trades(&mut v)))
        .collect()
}

/// Streaming accumulator for time-ordered trades (Binance bulk dumps): finalize
/// a slot the moment the cursor crosses into the next one, so only the current
/// slot's trades are ever resident.
struct SlotAcc {
    slot: Option<u64>,
    buf: Vec<(f64, f64)>,
}

impl SlotAcc {
    fn new() -> Self {
        SlotAcc {
            slot: None,
            buf: Vec::new(),
        }
    }
    fn push(&mut self, ts: u64, price: f64, size: f64, bucket: u64, out: &mut BTreeMap<u64, Agg>) {
        let slot = ts - ts % bucket;
        match self.slot {
            Some(cur) if cur == slot => {}
            Some(cur) => {
                self.flush(cur, out);
                self.slot = Some(slot);
            }
            None => self.slot = Some(slot),
        }
        self.buf.push((price, size));
    }
    fn flush(&mut self, slot: u64, out: &mut BTreeMap<u64, Agg>) {
        if self.buf.is_empty() {
            return;
        }
        let agg = Agg::from_trades(&mut self.buf);
        out.insert(slot, agg);
        self.buf.clear();
    }
    fn finalize(&mut self, out: &mut BTreeMap<u64, Agg>) {
        if let Some(slot) = self.slot.take() {
            self.flush(slot, out);
        }
    }
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

struct Config {
    from: Option<u64>,
    to: Option<u64>,
    bucket: u64,
    max_pages: usize,
    out_path: String,
    errors_path: String,
    quiet: bool,
}

fn parse_args() -> Result<Config> {
    let mut cfg = Config {
        from: None,
        to: None,
        bucket: 60,
        max_pages: 1000,
        out_path: "trades_vwap.ndjson".to_string(),
        errors_path: "errors_trades.ndjson".to_string(),
        quiet: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--from" => cfg.from = Some(take_u64(&mut args, "--from")?),
            other if other.starts_with("--from=") => {
                cfg.from = Some(other.trim_start_matches("--from=").parse()?)
            }
            "--to" => cfg.to = Some(take_u64(&mut args, "--to")?),
            other if other.starts_with("--to=") => {
                cfg.to = Some(other.trim_start_matches("--to=").parse()?)
            }
            "--bucket" => cfg.bucket = take_u64(&mut args, "--bucket")?,
            other if other.starts_with("--bucket=") => {
                cfg.bucket = other.trim_start_matches("--bucket=").parse()?
            }
            "--max-pages" => cfg.max_pages = take_u64(&mut args, "--max-pages")? as usize,
            other if other.starts_with("--max-pages=") => {
                cfg.max_pages = other.trim_start_matches("--max-pages=").parse()?
            }
            "--out" | "-o" => cfg.out_path = take_str(&mut args, "--out")?,
            other if other.starts_with("--out=") => {
                cfg.out_path = other.trim_start_matches("--out=").to_string()
            }
            "--errors" | "-e" => cfg.errors_path = take_str(&mut args, "--errors")?,
            other if other.starts_with("--errors=") => {
                cfg.errors_path = other.trim_start_matches("--errors=").to_string()
            }
            "--quiet" | "-q" => cfg.quiet = true,
            "-h" | "--help" => {
                println!(
                    "usage: dot-trades [--from <unix>] [--to <unix>] [--bucket <secs>]\n\
                     \x20                 [--max-pages <n>] [--out <file>] [--errors <file>] [--quiet]\n\
                     \n\
                     Backfills executed DOT trades across 6 venues for [from, to)\n\
                     (default: now-365d .. now) and writes per-bucket VWAP (by size)\n\
                     vs median estimators as NDJSON.\n\
                     \n\
                     Binance covers the full year via its bulk dumps; OKX/Coinbase\n\
                     paginate back over REST (bounded by --max-pages); Bybit/KuCoin/\n\
                     Crypto.com only expose a recent snapshot. --bucket defaults to 60s."
                );
                std::process::exit(0);
            }
            other => return Err(anyhow!("unknown argument: {other}")),
        }
    }
    if cfg.bucket == 0 {
        return Err(anyhow!("--bucket must be > 0"));
    }
    if let (Some(f), Some(t)) = (cfg.from, cfg.to) {
        if t <= f {
            return Err(anyhow!("--to must be greater than --from"));
        }
    }
    Ok(cfg)
}

fn take_str(it: &mut impl Iterator<Item = String>, flag: &str) -> Result<String> {
    it.next().ok_or_else(|| anyhow!("{flag} requires a value"))
}

fn take_u64(it: &mut impl Iterator<Item = String>, flag: &str) -> Result<u64> {
    take_str(it, flag)?
        .parse()
        .with_context(|| format!("invalid value for {flag}"))
}

// ---------------------------------------------------------------------------
// Retry
// ---------------------------------------------------------------------------

async fn with_retry<F, Fut, T>(mut f: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut delay_ms = 500u64;
    for i in 0..RETRY_ATTEMPTS {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if i + 1 == RETRY_ATTEMPTS => return Err(e),
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                delay_ms = (delay_ms * 2).min(8_000);
            }
        }
    }
    unreachable!()
}

// ---------------------------------------------------------------------------
// Download progress (one row per venue; copied from dot-divergence)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Prog(Arc<ProgInner>);

struct ProgInner {
    permille: AtomicU64,
    trades: AtomicU64,
    failed: AtomicBool,
}

impl Prog {
    fn new() -> Self {
        Prog(Arc::new(ProgInner {
            permille: AtomicU64::new(0),
            trades: AtomicU64::new(0),
            failed: AtomicBool::new(false),
        }))
    }
    fn set_frac(&self, f: f64) {
        let pm = (f.clamp(0.0, 1.0) * 1000.0) as u64;
        self.0.permille.store(pm, AtomicOrdering::Relaxed);
    }
    fn add_trades(&self, n: u64) {
        self.0.trades.fetch_add(n, AtomicOrdering::Relaxed);
    }
    fn finish(&self) {
        self.0.permille.store(1000, AtomicOrdering::Relaxed);
    }
    fn fail(&self) {
        self.0.failed.store(true, AtomicOrdering::Relaxed);
    }
}

fn progress_bar(permille: u64) -> String {
    const W: usize = 30;
    let filled = (permille.min(1000) as usize * W) / 1000;
    format!("[{}{}]", "#".repeat(filled), "-".repeat(W - filled))
}

fn draw_progress_tty(rows: &[(&'static str, Prog)], first: &mut bool) {
    use std::io::Write;
    let mut out = String::new();
    if !*first {
        out.push_str(&format!("\x1b[{}A", rows.len()));
    }
    *first = false;
    for (name, p) in rows {
        let pm = p.0.permille.load(AtomicOrdering::Relaxed);
        let trades = p.0.trades.load(AtomicOrdering::Relaxed);
        let status = if p.0.failed.load(AtomicOrdering::Relaxed) {
            "FAILED".to_string()
        } else {
            format!("{:5.1}%", pm.min(1000) as f64 / 10.0)
        };
        out.push_str(&format!(
            "{name:<11} {} {status:>7}  {trades} trades\x1b[K\n",
            progress_bar(pm)
        ));
    }
    eprint!("{out}");
    let _ = std::io::stderr().flush();
}

fn draw_progress_plain(rows: &[(&'static str, Prog)]) {
    let parts: Vec<String> = rows
        .iter()
        .map(|(name, p)| {
            if p.0.failed.load(AtomicOrdering::Relaxed) {
                format!("{name} FAILED")
            } else {
                format!(
                    "{name} {:.0}%",
                    p.0.permille.load(AtomicOrdering::Relaxed).min(1000) as f64 / 10.0
                )
            }
        })
        .collect();
    eprintln!("progress: {}", parts.join(" | "));
}

async fn render_progress(rows: Vec<(&'static str, Prog)>, stop: Arc<AtomicBool>, tty: bool) {
    let tick = Duration::from_millis(if tty { 500 } else { 30_000 });
    let mut first = true;
    loop {
        let stopping = stop.load(AtomicOrdering::Relaxed);
        if tty {
            draw_progress_tty(&rows, &mut first);
        } else {
            draw_progress_plain(&rows);
        }
        if stopping {
            break;
        }
        tokio::time::sleep(tick).await;
    }
}

// ---------------------------------------------------------------------------
// Civil-date helpers (Howard Hinnant) + ISO-8601
// ---------------------------------------------------------------------------

/// Days-since-epoch → (year, month, day).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (y + if m <= 2 { 1 } else { 0 }, m, d)
}

/// (year, month, day) → days-since-epoch.
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = m as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn ymd(ts: u64) -> (i64, u32, u32) {
    civil_from_days((ts / 86_400) as i64)
}

fn ts_from_ymd(y: i64, m: u32, d: u32) -> u64 {
    (days_from_civil(y, m, d) * 86_400) as u64
}

fn next_month(y: i64, m: u32) -> (i64, u32) {
    if m == 12 {
        (y + 1, 1)
    } else {
        (y, m + 1)
    }
}

fn iso8601(ts: u64) -> String {
    let (y, m, d) = ymd(ts);
    let secs = ts % 86_400;
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        secs / 3_600,
        (secs % 3_600) / 60,
        secs % 60
    )
}

/// Parse "YYYY-MM-DDTHH:MM:SS[.fff][Z]" (Coinbase) → unix seconds (UTC).
fn parse_iso8601(s: &str) -> Result<u64> {
    let (date, time) = s
        .split_once('T')
        .ok_or_else(|| anyhow!("bad timestamp {s:?}"))?;
    let mut dp = date.split('-');
    let y: i64 = dp.next().unwrap_or("").parse().context("year")?;
    let mo: u32 = dp.next().unwrap_or("").parse().context("month")?;
    let d: u32 = dp.next().unwrap_or("").parse().context("day")?;
    let hms = &time.get(..8).ok_or_else(|| anyhow!("short time {s:?}"))?;
    let mut tp = hms.split(':');
    let h: u64 = tp.next().unwrap_or("").parse().context("hour")?;
    let mi: u64 = tp.next().unwrap_or("").parse().context("minute")?;
    let se: u64 = tp.next().unwrap_or("").parse().context("second")?;
    Ok((days_from_civil(y, mo, d) as u64) * 86_400 + h * 3_600 + mi * 60 + se)
}

// ---------------------------------------------------------------------------
// Binance: bulk aggTrades dumps from data.binance.vision (full year)
// ---------------------------------------------------------------------------

/// GET raw bytes, returning `None` on 404 (a not-yet-published month/day).
async fn download_bytes(client: &reqwest::Client, url: &str) -> Result<Option<Vec<u8>>> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("request to {url} failed"))?;
    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let resp = resp
        .error_for_status()
        .with_context(|| format!("{url} returned an error status"))?;
    let bytes = resp
        .bytes()
        .await
        .with_context(|| format!("reading body of {url}"))?
        .to_vec();
    Ok(Some(bytes))
}

/// Decompress one aggTrades zip and stream its CSV rows into `acc`.
/// Columns: aggId,price,qty,firstId,lastId,time,isBuyerMaker,isBestMatch.
/// `time` is ms on older dumps, microseconds on newer ones — normalized here.
fn process_zip(
    bytes: Vec<u8>,
    from: u64,
    to: u64,
    bucket: u64,
    acc: &mut SlotAcc,
    out: &mut BTreeMap<u64, Agg>,
    prog: &Prog,
) -> Result<()> {
    let mut zip = zip::ZipArchive::new(std::io::Cursor::new(bytes)).context("opening zip")?;
    if zip.is_empty() {
        return Ok(());
    }
    let entry = zip.by_index(0).context("reading zip entry")?;
    let reader = std::io::BufReader::new(entry);
    let mut n = 0u64;
    for line in reader.lines() {
        let line = line.context("reading csv line")?;
        if line.is_empty() {
            continue;
        }
        let mut it = line.split(',');
        let c0 = it.next().unwrap_or("");
        // Header rows (present on some newer dumps) start with a letter.
        if c0.is_empty() || c0.as_bytes()[0].is_ascii_alphabetic() {
            continue;
        }
        let price_s = it.next().unwrap_or("");
        let qty_s = it.next().unwrap_or("");
        it.next(); // firstId
        it.next(); // lastId
        let time_s = it.next().unwrap_or("");
        let (price, qty, t_raw) = match (
            price_s.parse::<f64>(),
            qty_s.parse::<f64>(),
            time_s.trim().parse::<u64>(),
        ) {
            (Ok(p), Ok(q), Ok(t)) => (p, q, t),
            _ => continue,
        };
        // > ~14 digits means microseconds; fold down to milliseconds.
        let t_ms = if t_raw > 100_000_000_000_000 {
            t_raw / 1000
        } else {
            t_raw
        };
        let ts = t_ms / 1000;
        if ts < from || ts >= to {
            continue;
        }
        acc.push(ts, price, qty, bucket, out);
        n += 1;
    }
    prog.add_trades(n);
    Ok(())
}

async fn fetch_binance(
    client: &reqwest::Client,
    from: u64,
    to: u64,
    bucket: u64,
    prog: &Prog,
) -> Result<BTreeMap<u64, Agg>> {
    const SYMBOL: &str = "DOTUSDT";
    let mut out = BTreeMap::new();
    let mut acc = SlotAcc::new();
    let (mut y, mut m, _) = ymd(from);
    loop {
        let month_start = ts_from_ymd(y, m, 1);
        if month_start >= to {
            break;
        }
        let (ny, nm) = next_month(y, m);
        let month_end = ts_from_ymd(ny, nm, 1);

        let monthly = format!(
            "https://data.binance.vision/data/spot/monthly/aggTrades/{SYMBOL}/{SYMBOL}-aggTrades-{y:04}-{m:02}.zip"
        );
        match with_retry(|| download_bytes(client, &monthly)).await? {
            Some(bytes) => process_zip(bytes, from, to, bucket, &mut acc, &mut out, prog)?,
            None => {
                // No monthly dump yet (current month) — fall back to daily files
                // for the days of this month that fall inside the window.
                let mut day = month_start.max(from - from % 86_400);
                while day < month_end && day < to {
                    let (dy, dm, dd) = ymd(day);
                    let daily = format!(
                        "https://data.binance.vision/data/spot/daily/aggTrades/{SYMBOL}/{SYMBOL}-aggTrades-{dy:04}-{dm:02}-{dd:02}.zip"
                    );
                    if let Some(bytes) = with_retry(|| download_bytes(client, &daily)).await? {
                        process_zip(bytes, from, to, bucket, &mut acc, &mut out, prog)?;
                    }
                    day += 86_400;
                }
            }
        }

        prog.set_frac((month_start.saturating_sub(from)) as f64 / (to - from) as f64);
        y = ny;
        m = nm;
    }
    acc.finalize(&mut out);
    Ok(out)
}

// ---------------------------------------------------------------------------
// Coinbase: REST trades, paginate back via the cb-after cursor header
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct CbTrade {
    time: String,
    price: String,
    size: String,
}

async fn cb_page(
    client: &reqwest::Client,
    url: &str,
) -> Result<(Vec<CbTrade>, Option<String>)> {
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("request to {url} failed"))?
        .error_for_status()
        .with_context(|| format!("{url} returned an error status"))?;
    let next = resp
        .headers()
        .get("cb-after")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let rows: Vec<CbTrade> = resp.json().await.context("decoding coinbase trades")?;
    Ok((rows, next))
}

async fn fetch_coinbase(
    client: &reqwest::Client,
    from: u64,
    to: u64,
    bucket: u64,
    max_pages: usize,
    prog: &Prog,
) -> Result<BTreeMap<u64, Agg>> {
    let mut trades = Vec::new();
    let mut after: Option<String> = None;
    let mut pages = 0usize;
    loop {
        let url = match &after {
            Some(a) => format!(
                "https://api.exchange.coinbase.com/products/DOT-USD/trades?limit=1000&after={a}"
            ),
            None => "https://api.exchange.coinbase.com/products/DOT-USD/trades?limit=1000".to_string(),
        };
        let (rows, next) = with_retry(|| cb_page(client, &url)).await?;
        if rows.is_empty() {
            break;
        }
        let mut oldest = u64::MAX;
        for r in &rows {
            let ts = parse_iso8601(&r.time)?;
            oldest = oldest.min(ts);
            if ts < from || ts >= to {
                continue;
            }
            trades.push((ts, parse_price(&r.price)?, parse_price(&r.size)?));
        }
        prog.add_trades(rows.len() as u64);
        pages += 1;
        prog.set_frac((to.saturating_sub(oldest)) as f64 / (to - from) as f64);
        if oldest < from || next.is_none() || pages >= max_pages {
            break;
        }
        after = next;
        tokio::time::sleep(Duration::from_millis(PER_CALL_DELAY_MS)).await;
    }
    Ok(bucketize(trades, bucket))
}

// ---------------------------------------------------------------------------
// OKX: REST history-trades, paginate back by tradeId
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct OkxResp {
    data: Vec<OkxTrade>,
}
#[derive(Deserialize)]
struct OkxTrade {
    #[serde(rename = "tradeId")]
    trade_id: String,
    px: String,
    sz: String,
    ts: String,
}

async fn fetch_okx(
    client: &reqwest::Client,
    from: u64,
    to: u64,
    bucket: u64,
    max_pages: usize,
    prog: &Prog,
) -> Result<BTreeMap<u64, Agg>> {
    let mut trades = Vec::new();
    let mut after: Option<String> = None;
    let mut pages = 0usize;
    loop {
        let url = match &after {
            Some(a) => format!(
                "https://www.okx.com/api/v5/market/history-trades?instId=DOT-USDT&type=1&limit=100&after={a}"
            ),
            None => "https://www.okx.com/api/v5/market/history-trades?instId=DOT-USDT&type=1&limit=100".to_string(),
        };
        let resp: OkxResp = with_retry(|| get_json(client, &url)).await?;
        if resp.data.is_empty() {
            break;
        }
        let mut oldest = u64::MAX;
        let mut oldest_id = String::new();
        for r in &resp.data {
            let t_ms: u64 = r.ts.parse().context("okx ts")?;
            let ts = t_ms / 1000;
            if ts < oldest {
                oldest = ts;
                oldest_id = r.trade_id.clone();
            }
            if ts < from || ts >= to {
                continue;
            }
            trades.push((ts, parse_price(&r.px)?, parse_price(&r.sz)?));
        }
        prog.add_trades(resp.data.len() as u64);
        pages += 1;
        prog.set_frac((to.saturating_sub(oldest)) as f64 / (to - from) as f64);
        if oldest < from || oldest_id.is_empty() || pages >= max_pages {
            break;
        }
        after = Some(oldest_id);
        tokio::time::sleep(Duration::from_millis(PER_CALL_DELAY_MS)).await;
    }
    Ok(bucketize(trades, bucket))
}

// ---------------------------------------------------------------------------
// Bybit / KuCoin / Crypto.com: recent-snapshot-only (single call each)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct BybitResp {
    result: BybitResult,
}
#[derive(Deserialize)]
struct BybitResult {
    list: Vec<BybitTrade>,
}
#[derive(Deserialize)]
struct BybitTrade {
    price: String,
    size: String,
    time: String,
}

async fn fetch_bybit(
    client: &reqwest::Client,
    from: u64,
    to: u64,
    bucket: u64,
    prog: &Prog,
) -> Result<BTreeMap<u64, Agg>> {
    let url =
        "https://api.bybit.com/v5/market/recent-trade?category=spot&symbol=DOTUSDT&limit=1000";
    let resp: BybitResp = with_retry(|| get_json(client, url)).await?;
    let mut trades = Vec::new();
    for r in &resp.result.list {
        let ts = r.time.parse::<u64>().context("bybit time")? / 1000;
        if ts < from || ts >= to {
            continue;
        }
        trades.push((ts, parse_price(&r.price)?, parse_price(&r.size)?));
    }
    prog.add_trades(resp.result.list.len() as u64);
    Ok(bucketize(trades, bucket))
}

#[derive(Deserialize)]
struct KucoinResp {
    data: Vec<KucoinTrade>,
}
#[derive(Deserialize)]
struct KucoinTrade {
    price: String,
    size: String,
    time: u64, // nanoseconds
}

async fn fetch_kucoin(
    client: &reqwest::Client,
    from: u64,
    to: u64,
    bucket: u64,
    prog: &Prog,
) -> Result<BTreeMap<u64, Agg>> {
    let url = "https://api.kucoin.com/api/v1/market/histories?symbol=DOT-USDT";
    let resp: KucoinResp = with_retry(|| get_json(client, url)).await?;
    let mut trades = Vec::new();
    for r in &resp.data {
        let ts = r.time / 1_000_000_000;
        if ts < from || ts >= to {
            continue;
        }
        trades.push((ts, parse_price(&r.price)?, parse_price(&r.size)?));
    }
    prog.add_trades(resp.data.len() as u64);
    Ok(bucketize(trades, bucket))
}

#[derive(Deserialize)]
struct CryptoComResp {
    result: CryptoComResult,
}
#[derive(Deserialize)]
struct CryptoComResult {
    data: Vec<CryptoComTrade>,
}
#[derive(Deserialize)]
struct CryptoComTrade {
    p: String,
    q: String,
    t: u64, // milliseconds
}

async fn fetch_cryptocom(
    client: &reqwest::Client,
    from: u64,
    to: u64,
    bucket: u64,
    prog: &Prog,
) -> Result<BTreeMap<u64, Agg>> {
    let url =
        "https://api.crypto.com/exchange/v1/public/get-trades?instrument_name=DOT_USD&count=1000";
    let resp: CryptoComResp = with_retry(|| get_json(client, url)).await?;
    let mut trades = Vec::new();
    for r in &resp.result.data {
        let ts = r.t / 1000;
        if ts < from || ts >= to {
            continue;
        }
        trades.push((ts, parse_price(&r.p)?, parse_price(&r.q)?));
    }
    prog.add_trades(resp.result.data.len() as u64);
    Ok(bucketize(trades, bucket))
}

// ---------------------------------------------------------------------------
// Orchestration
// ---------------------------------------------------------------------------

type FetchResult = std::result::Result<BTreeMap<u64, Agg>, String>;

async fn wrap<F>(fut: F, prog: &Prog) -> FetchResult
where
    F: std::future::Future<Output = Result<BTreeMap<u64, Agg>>>,
{
    match fut.await {
        Ok(v) => {
            prog.finish();
            Ok(v)
        }
        Err(e) => {
            prog.fail();
            Err(format!("{:#}", e))
        }
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let cfg = parse_args()?;
    let now = unix_secs();
    let from = {
        let f = cfg.from.unwrap_or(now.saturating_sub(365 * 86_400));
        f - f % cfg.bucket
    };
    let to = {
        let t = cfg.to.unwrap_or(now);
        t - t % cfg.bucket
    };
    if to <= from {
        return Err(anyhow!("empty window: to ({to}) <= from ({from})"));
    }

    let client = reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .timeout(CLIENT_TIMEOUT)
        .build()
        .context("building HTTP client")?;

    if !cfg.quiet {
        eprintln!(
            "fetching trades from {} to {} ({}s buckets)",
            iso8601(from),
            iso8601(to),
            cfg.bucket
        );
        eprintln!("out    -> {}", cfg.out_path);
        eprintln!("errors -> {}", cfg.errors_path);
    }

    let progs: Vec<Prog> = EXCHANGES.iter().map(|_| Prog::new()).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let renderer = if cfg.quiet {
        None
    } else {
        let rows: Vec<(&'static str, Prog)> = EXCHANGES
            .iter()
            .copied()
            .zip(progs.iter().cloned())
            .collect();
        let tty = std::io::stderr().is_terminal();
        Some(tokio::spawn(render_progress(rows, stop.clone(), tty)))
    };

    let (binance, okx, coinbase, bybit, kucoin, cryptocom) = tokio::join!(
        wrap(fetch_binance(&client, from, to, cfg.bucket, &progs[0]), &progs[0]),
        wrap(
            fetch_okx(&client, from, to, cfg.bucket, cfg.max_pages, &progs[1]),
            &progs[1]
        ),
        wrap(
            fetch_coinbase(&client, from, to, cfg.bucket, cfg.max_pages, &progs[2]),
            &progs[2]
        ),
        wrap(fetch_bybit(&client, from, to, cfg.bucket, &progs[3]), &progs[3]),
        wrap(fetch_kucoin(&client, from, to, cfg.bucket, &progs[4]), &progs[4]),
        wrap(
            fetch_cryptocom(&client, from, to, cfg.bucket, &progs[5]),
            &progs[5]
        ),
    );

    stop.store(true, AtomicOrdering::Relaxed);
    if let Some(handle) = renderer {
        let _ = handle.await;
    }

    let fetched: Vec<(&'static str, FetchResult)> = vec![
        ("Binance", binance),
        ("OKX", okx),
        ("Coinbase", coinbase),
        ("Bybit", bybit),
        ("KuCoin", kucoin),
        ("Crypto.com", cryptocom),
    ];

    let mut by_exchange: BTreeMap<&'static str, BTreeMap<u64, Agg>> = BTreeMap::new();
    let mut fetch_errors: Vec<(&'static str, String)> = Vec::new();
    for (name, res) in fetched {
        match res {
            Ok(map) if !map.is_empty() => {
                by_exchange.insert(name, map);
            }
            Ok(_) => fetch_errors.push((name, "no trades in window".to_string())),
            Err(e) => fetch_errors.push((name, e)),
        }
    }
    if !cfg.quiet {
        for (name, msg) in &fetch_errors {
            eprintln!("{name}: {msg}");
        }
    }
    if !fetch_errors.is_empty() {
        if let Some(file) = open_sink(Some(&cfg.errors_path))?.as_mut() {
            let mut obj = serde_json::Map::new();
            obj.insert("ts".to_string(), from.into());
            for (name, msg) in &fetch_errors {
                obj.insert((*name).to_string(), serde_json::json!(msg));
            }
            write_line(file, &obj)?;
        }
    }

    // One row per slot covered by any venue (nested per-venue, like vwap.ndjson).
    let slots: BTreeSet<u64> = by_exchange.values().flat_map(|m| m.keys().copied()).collect();
    let mut sink = open_sink(Some(&cfg.out_path))?;
    let mut rows_written = 0u64;
    if let Some(file) = sink.as_mut() {
        for slot in &slots {
            let mut obj = serde_json::Map::new();
            obj.insert("ts".to_string(), (*slot).into());
            for ex in EXCHANGES {
                if let Some(agg) = by_exchange.get(*ex).and_then(|m| m.get(slot)) {
                    obj.insert((*ex).to_string(), agg.to_json());
                }
            }
            write_line(file, &obj)?;
            rows_written += 1;
        }
    }

    print_summary(&cfg, from, to, &by_exchange, rows_written);
    Ok(())
}

fn print_summary(
    cfg: &Config,
    from: u64,
    to: u64,
    by_exchange: &BTreeMap<&'static str, BTreeMap<u64, Agg>>,
    rows_written: u64,
) {
    let total_slots = (to - from) / cfg.bucket;
    println!();
    println!(
        "window : {} .. {} ({} slots of {}s)",
        iso8601(from),
        iso8601(to),
        total_slots,
        cfg.bucket
    );
    println!("wrote  : {rows_written} rows -> {}", cfg.out_path);
    println!();
    println!(
        "{:<11} {:>10} {:>8} {:>12} {:>12}  span (UTC)",
        "venue", "trades", "slots", "mean|Δ|bps", "med|Δ|bps"
    );
    for ex in EXCHANGES {
        let Some(map) = by_exchange.get(*ex) else {
            println!("{ex:<11} {:>10} {:>8}", "-", 0);
            continue;
        };
        let trades: u64 = map.values().map(|a| a.count).sum();
        // |vwap - median| in bps per slot (skip slots with a zero median).
        let mut bps: Vec<f64> = map
            .values()
            .filter(|a| a.median > 0.0)
            .map(|a| ((a.vwap / a.median - 1.0) * 10_000.0).abs())
            .collect();
        let mean_bps = if bps.is_empty() {
            0.0
        } else {
            bps.iter().sum::<f64>() / bps.len() as f64
        };
        bps.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
        let med_bps = if bps.is_empty() {
            0.0
        } else {
            bps[bps.len() / 2]
        };
        let first = map.keys().next().copied().unwrap_or(0);
        let last = map.keys().next_back().copied().unwrap_or(0);
        println!(
            "{ex:<11} {trades:>10} {:>8} {mean_bps:>12.3} {med_bps:>12.3}  {} .. {}",
            map.len(),
            iso8601(first),
            iso8601(last)
        );
    }
    println!();
    println!(
        "coverage: {} of {} slots filled by \u{2265}1 venue ({:.1}%)",
        rows_written,
        total_slots,
        rows_written as f64 / total_slots.max(1) as f64 * 100.0
    );
}
