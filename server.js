/*
COIN SNIPER V2.1 — SIX ENGINE PAPER-TRADING SYSTEM
Node.js 18+ | Single file | Public market data only | PAPER ONLY

Engines:
1) Whale Radar: detects unusually large aggressive trades from recent public trades.
2) Liquidity Intelligence: evaluates order-book imbalance, depth and visible walls.
3) Accumulation/Distribution: estimates absorption and price/volume compression.
4) Liquidation Hunter: uses public liquidation feeds where available, plus OI/funding
   changes as context. Liquidation estimates are NOT treated as confirmed events.
5) Sniper Entry: confirms breakouts/retests/momentum and calculates ATR-based levels.
6) Adaptive Brain: scores evidence, classifies regime, selects LONG/SHORT/WAIT.

Important limitations:
- Exchange public APIs differ. Some endpoints may be unavailable or rate-limited.
- A visible order-book wall can be cancelled; it is not proof of a real participant.
- Public data cannot identify a market maker or prove its intent.
- This system never sends orders. All positions are simulated locally.
- Paper fills are approximations using current public prices, configured slippage and fees.
*/

'use strict';

const http = require('http');
const fs = require('fs');
const crypto = require('crypto');
const path = require('path');
const { URL } = require('url');

// V2.1 fixes: candle ordering, OKX contract sizes, realistic paper fills (wick-aware),
// equity double-counting, cost-aware stops, daily loss cap, signal/outcome logging.

const CONFIG = {
  port: Number(process.env.PORT || 3000),
  refreshMs: 30000,
  detailSymbols: 12,
  minQuoteVolumeUsd: 2_000_000,
  maxMarkets: 300,
  anchorSymbols: 4,       // always-analyzed top-volume coins; the rest of detailSymbols go to the hottest movers
  requestTimeoutMs: 9000,
  requestGapMs: 120,
  paper: {
    startingBalance: 1000,
    riskPct: 0.5,          // risk budget per simulated position
    maxOpenPositions: 5,
    maxConcurrentPerSymbol: 1,
    trailMode: 2,           // 0 = break-even after target 1 only; 1 = stop jumps to the target just hit; 2 = ladder: T1 -> break-even, T2 -> T1
    reentryCooldownMin: 45, // no new paper trade on a symbol for N minutes after one closes there
    feeRate: 0.0005,       // 0.05% each side, configurable approximation
    slippageBps: 5,        // 0.05% simulated slippage
    maxLeverage: 3,
    minScore: Number(process.env.MIN_SCORE || 42),
    minStopPct: 0.6,       // round-trip cost (~0.2%) must stay ~1/3 of 1R or less
    maxDailyLossPct: 5     // stop opening new paper trades after this daily loss (% of start balance)
  },
  logFile: process.env.LOG_FILE || path.join(__dirname, 'coin-sniper-log.jsonl'),
  settingsFile: process.env.SETTINGS_FILE || path.join(__dirname, 'coin-sniper-settings.json'),
  excludeSymbols: process.env.EXCLUDE_SYMBOLS || 'ANTHROPIC,SKHYNIX,KORU,MSTU',
  stateFile: process.env.STATE_FILE || path.join(__dirname, 'coin-sniper-state.json'),
  logMaxBytes: 5 * 1024 * 1024,
  snapshotEveryMs: 10 * 60_000,
  outcomeChecksMin: [15, 60],
  nearMissScore: Number(process.env.NEAR_MISS_SCORE || 30)
};

const EXCHANGES = ['Binance', 'Bybit', 'OKX', 'Bitget'];
const state = {
  mode: 'PAPER_ONLY',
  startedAt: Date.now(),
  lastUpdate: null,
  updating: false,
  exchangeStatus: {},
  markets: [],
  signals: [],
  alerts: [],
  openPositions: [],
  closedPositions: [],
  engineHealth: {},
  errors: [],
  paper: {
    startingBalance: CONFIG.paper.startingBalance,
    balance: CONFIG.paper.startingBalance,
    equity: CONFIG.paper.startingBalance,
    realizedPnl: 0,
    unrealizedPnl: 0,
    feesPaid: 0
  },
  settings: {
    refreshMs: CONFIG.refreshMs,
    minScore: CONFIG.paper.minScore,
    riskPct: CONFIG.paper.riskPct,
    paperOnly: true
  }
};

const history = new Map();       // symbol -> compact time series
const lastSignalAt = new Map();  // symbol:side -> timestamp
const lastTradeAt = new Map();
const fundingPrevious = new Map();
const pendingOutcomes = [];      // candidates waiting for 15m/60m follow-up
const outcomes = [];             // finished follow-ups (last 500)
const okxContracts = { map: new Map(), loadedAt: 0 }; // instId -> base-coin size per contract

let logWrites = 0;
let lastSnapshotAt = 0;
function logLine(obj) {
  const line = JSON.stringify({ t: new Date().toISOString(), ...obj }) + '\n';
  if (obj.type === 'paper_open' || obj.type === 'paper_close' || obj.type === 'settings_change' || obj.type === 'portfolio_reset' || obj.type === 'balance_adjust') scheduleBackup();
  fs.appendFile(CONFIG.logFile, line, () => {});
  if (++logWrites % 200 === 0) {            // cheap size check; keep one rotated copy
    fs.stat(CONFIG.logFile, (e, st) => {
      if (!e && st.size > CONFIG.logMaxBytes) fs.rename(CONFIG.logFile, CONFIG.logFile + '.old', () => {});
    });
  }
}

// ---- persistence: survives restarts only if the disk survives (Render free tier wipes it) ----
function buildSnapshot(withTime = true) {
  return {
    ...(withTime ? { savedAt: Date.now() } : {}), paper: state.paper,
    openPositions: state.openPositions, closedPositions: state.closedPositions.slice(0, 300),
    signals: state.signals.slice(0, 100), alerts: state.alerts.slice(0, 100),
    pendingOutcomes, outcomes: outcomes.slice(0, 500),
    lastTradeAt: [...lastTradeAt], lastSignalAt: [...lastSignalAt]
  };
}

// ---- permanent backup to a PRIVATE GitHub repo (env: GITHUB_TOKEN, BACKUP_REPO=owner/repo) ----
const BACKUP = {
  enabled: !!(process.env.GITHUB_TOKEN && /^[\w.-]+\/[\w.-]+$/.test(process.env.BACKUP_REPO || '')),
  repo: process.env.BACKUP_REPO || '', branch: process.env.BACKUP_BRANCH || '',
  shas: new Map(), hashes: new Map(), timer: null, running: false,
  lastOkAt: null, lastError: null, lastRestore: null
};
async function gh(method, filePath, body, raw) {
  const ctl = new AbortController(); const t = setTimeout(() => ctl.abort(), 20000);
  try {
    const q = BACKUP.branch && method === 'GET' ? `?ref=${encodeURIComponent(BACKUP.branch)}` : '';
    const r = await fetch(`https://api.github.com/repos/${BACKUP.repo}/contents/${filePath}${q}`, {
      method, signal: ctl.signal, body: body ? JSON.stringify(body) : undefined,
      headers: { 'Authorization': `Bearer ${process.env.GITHUB_TOKEN}`, 'Accept': raw ? 'application/vnd.github.raw+json' : 'application/vnd.github+json',
        'X-GitHub-Api-Version': '2022-11-28', 'User-Agent': 'CoinSniper-Backup', ...(body ? { 'Content-Type': 'application/json' } : {}) }
    });
    return r;
  } finally { clearTimeout(t); }
}
async function ghGetRaw(filePath) {
  const r = await gh('GET', filePath, null, true);
  if (r.status === 404) return null;
  if (!r.ok) throw new Error(`GitHub GET ${r.status}`);
  return await r.text();
}
async function ghSha(filePath) {
  const r = await gh('GET', filePath);
  if (r.status === 404) return null;
  if (!r.ok) throw new Error(`GitHub GET ${r.status}`);
  return (await r.json()).sha || null;
}
async function ghPut(filePath, text, message) {
  for (let attempt = 0; attempt < 2; attempt++) {
    if (!BACKUP.shas.has(filePath)) BACKUP.shas.set(filePath, await ghSha(filePath));
    const body = { message, content: Buffer.from(text, 'utf8').toString('base64'), ...(BACKUP.shas.get(filePath) ? { sha: BACKUP.shas.get(filePath) } : {}), ...(BACKUP.branch ? { branch: BACKUP.branch } : {}) };
    const r = await gh('PUT', filePath, body);
    if (r.ok) { BACKUP.shas.set(filePath, (await r.json()).content.sha); return; }
    if (r.status === 409 || r.status === 422) { BACKUP.shas.delete(filePath); continue; }
    throw new Error(`GitHub PUT ${r.status}`);
  }
  throw new Error('GitHub PUT conflict');
}
async function pushIfChanged(filePath, text, hashBasis) {
  const h = crypto.createHash('sha1').update(hashBasis || text).digest('hex');
  if (BACKUP.hashes.get(filePath) === h) return;
  await ghPut(filePath, text, `backup ${filePath} ${new Date().toISOString()}`);
  BACKUP.hashes.set(filePath, h);
}
async function backupNow() {
  if (!BACKUP.enabled || BACKUP.running) return;
  BACKUP.running = true;
  try {
    await pushIfChanged('state.json', JSON.stringify(buildSnapshot(true)), JSON.stringify(buildSnapshot(false)));
    const cfg = JSON.stringify({ _v: SETTINGS_VERSION, ...Object.fromEntries(SETTINGS.map(f => [f.key, f.get()])) }, null, 2);
    await pushIfChanged('settings.json', cfg);
    let txt = ''; try { txt = fs.readFileSync(CONFIG.logFile, 'utf8'); } catch (e) { /* no log yet */ }
    const byDay = new Map();
    for (const line of txt.split('\n')) { if (!line) continue; const d = line.slice(6, 16); if (/^\d{4}-\d\d-\d\d$/.test(d)) byDay.set(d, (byDay.get(d) || '') + line + '\n'); }
    for (const d of [...byDay.keys()].sort().slice(-2)) await pushIfChanged(`logs/${d}.jsonl`, byDay.get(d));
    BACKUP.lastOkAt = Date.now(); BACKUP.lastError = null;
  } catch (e) { BACKUP.lastError = String(e.message || e).replace(/Bearer\s+\S+/g, '').slice(0, 160); }
  finally { BACKUP.running = false; }
}
function scheduleBackup() {
  if (!BACKUP.enabled || BACKUP.timer) return;
  BACKUP.timer = setTimeout(() => { BACKUP.timer = null; backupNow(); }, 30_000);
}
async function restoreFromGithub() {
  if (!BACKUP.enabled) return;
  try {
    for (const [remote, local] of [['state.json', CONFIG.stateFile], ['settings.json', CONFIG.settingsFile]]) {
      if (fs.existsSync(local)) continue;                 // a persistent disk wins
      const txt = await ghGetRaw(remote); if (txt) fs.writeFileSync(local, txt);
    }
    if (!fs.existsSync(CONFIG.logFile)) {
      const day = ms => new Date(Date.now() - ms).toISOString().slice(0, 10);
      let all = ''; for (const d of [day(86400000), day(0)]) { const t = await ghGetRaw(`logs/${d}.jsonl`); if (t) all += t; }
      if (all) fs.writeFileSync(CONFIG.logFile, all);
    }
    BACKUP.lastRestore = Date.now(); BACKUP.lastError = null;
  } catch (e) { BACKUP.lastError = 'restore: ' + String(e.message || e).slice(0, 120); }
}

function saveState() {
  const snap = {
    savedAt: Date.now(), paper: state.paper,
    openPositions: state.openPositions, closedPositions: state.closedPositions.slice(0, 300),
    signals: state.signals.slice(0, 100), alerts: state.alerts.slice(0, 100),
    pendingOutcomes, outcomes: outcomes.slice(0, 500),
    lastTradeAt: [...lastTradeAt], lastSignalAt: [...lastSignalAt]
  };
  fs.writeFile(CONFIG.stateFile + '.tmp', JSON.stringify(snap), e => {
    if (!e) fs.rename(CONFIG.stateFile + '.tmp', CONFIG.stateFile, () => {});
  });
}
function loadState() {
  try {
    const snap = JSON.parse(fs.readFileSync(CONFIG.stateFile, 'utf8'));
    Object.assign(state.paper, snap.paper || {});
    state.openPositions = snap.openPositions || [];
    state.closedPositions = snap.closedPositions || [];
    state.signals = snap.signals || []; state.alerts = snap.alerts || [];
    pendingOutcomes.push(...(snap.pendingOutcomes || []));
    outcomes.push(...(snap.outcomes || []));
    for (const [k, v] of snap.lastTradeAt || []) lastTradeAt.set(k, v);
    for (const [k, v] of snap.lastSignalAt || []) lastSignalAt.set(k, v);
    console.log('State restored from', CONFIG.stateFile, 'saved', new Date(snap.savedAt).toISOString());
  } catch (e) { /* first run or no disk: start fresh */ }
}

const sleep = ms => new Promise(r => setTimeout(r, ms));
const n = v => {
  const x = Number(v);
  return Number.isFinite(x) ? x : 0;
};
const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
const round = (v, d = 4) => {
  const p = 10 ** d;
  return Math.round(n(v) * p) / p;
};
const mean = a => a.length ? a.reduce((s, x) => s + x, 0) / a.length : 0;
const median = a => {
  const x = a.filter(Number.isFinite).slice().sort((p, q) => p - q);
  if (!x.length) return 0;
  const m = Math.floor(x.length / 2);
  return x.length % 2 ? x[m] : (x[m - 1] + x[m]) / 2;
};
const pct = (a, b) => b ? ((a - b) / b) * 100 : 0;
const safeSymbol = s => String(s || '').toUpperCase().replace(/[-_:]/g, '').replace(/\.P$/, '');

// Per-host cooldown: after HTTP 418/429/451 stop hitting that host for a while.
// Hammering a host that already rate-limited us makes the ban longer (Binance escalates 418 bans).
const hostCooldown = new Map(); // host -> { until, status }
function cooldownMs(status, retryAfterSec) {
  if (Number.isFinite(retryAfterSec) && retryAfterSec > 0) return Math.min(retryAfterSec, 3600) * 1000;
  return (status === 451 ? 30 : 10) * 60 * 1000;
}

async function getJson(url, label = 'API') {
  let host = '';
  try { host = new URL(url).host; } catch (_) {}
  const cd = host && hostCooldown.get(host);
  if (cd && Date.now() < cd.until) {
    throw new Error(`${label}: HTTP ${cd.status} (paused ${Math.ceil((cd.until - Date.now()) / 60000)}m)`);
  }
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), CONFIG.requestTimeoutMs);
  try {
    const r = await fetch(url, {
      signal: controller.signal,
      headers: { 'Accept': 'application/json', 'User-Agent': 'CoinSniper-Paper/2.0' }
    });
    if (!r.ok) {
      if (host && (r.status === 418 || r.status === 429 || r.status === 451)) {
        const ra = Number(r.headers.get('retry-after'));
        hostCooldown.set(host, { until: Date.now() + cooldownMs(r.status, ra), status: r.status });
      }
      throw new Error(`${label}: HTTP ${r.status}`);
    }
    if (host) hostCooldown.delete(host);
    return await r.json();
  } finally {
    clearTimeout(timer);
  }
}

async function getJsonSafe(url, label) {
  try { return await getJson(url, label); }
  catch (e) { return { __error: String(e.message || e) }; }
}

function normalizeTicker(exchange, x) {
  if (exchange === 'Binance') return {
    exchange, symbol: safeSymbol(x.symbol), price: n(x.lastPrice),
    change24h: n(x.priceChangePercent), quoteVolume: n(x.quoteVolume),
    high24h: n(x.highPrice), low24h: n(x.lowPrice), sourceTime: Date.now()
  };
  if (exchange === 'Bybit') return {
    exchange, symbol: safeSymbol(x.symbol), price: n(x.lastPrice),
    change24h: n(x.price24hPcnt) * 100, quoteVolume: n(x.turnover24h),
    high24h: n(x.highPrice24h), low24h: n(x.lowPrice24h), sourceTime: Date.now()
  };
  if (exchange === 'OKX') {
    const last = n(x.last), open = n(x.open24h);
    return {
      exchange, symbol: safeSymbol(String(x.instId || '').replace('-SWAP', '').replace('-', '')),
      price: last, change24h: pct(last, open),
      quoteVolume: n(x.volCcy24h) * last, high24h: n(x.high24h),
      low24h: n(x.low24h), sourceTime: Date.now()
    };
  }
  return {
    exchange, symbol: safeSymbol(x.symbol), price: n(x.lastPr),
    change24h: n(x.change24h) * 100,
    quoteVolume: n(x.usdtVolume || x.quoteVol || x.quoteVolume),
    high24h: n(x.high24h), low24h: n(x.low24h), sourceTime: Date.now()
  };
}

async function fetchTickers() {
  const jobs = [
    ['Binance', 'https://fapi.binance.com/fapi/v1/ticker/24hr'],
    ['Bybit', 'https://api.bybit.com/v5/market/tickers?category=linear'],
    ['OKX', 'https://www.okx.com/api/v5/market/tickers?instType=SWAP'],
    ['Bitget', 'https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES']
  ];
  const all = [];
  await Promise.all(jobs.map(async ([name, url]) => {
    try {
      const data = await getJson(url, name);
      let rows = [];
      if (name === 'Binance') rows = Array.isArray(data) ? data : [];
      if (name === 'Bybit') {
        if (data.retCode !== 0) throw new Error(data.retMsg || 'Bybit response error');
        rows = data.result?.list || [];
      }
      if (name === 'OKX') {
        if (data.code !== '0') throw new Error(data.msg || 'OKX response error');
        rows = data.data || [];
      }
      if (name === 'Bitget') {
        if (data.code !== '00000') throw new Error(data.msg || 'Bitget response error');
        rows = data.data || [];
      }
      const normalized = rows.map(x => normalizeTicker(name, x))
        .filter(x => x.symbol.endsWith('USDT') && x.price > 0 && x.quoteVolume > 0);
      all.push(...normalized);
      state.exchangeStatus[name] = { online: true, instruments: normalized.length, updatedAt: Date.now(), error: null };
    } catch (e) {
      state.exchangeStatus[name] = { online: false, instruments: 0, updatedAt: Date.now(), error: String(e.message || e) };
      state.errors.unshift({ exchange: name, message: String(e.message || e), time: Date.now() });
    }
  }));
  return all;
}

// Non-crypto perpetuals (metals, tokenized stocks/ETFs) follow traditional market hours and behave differently.
const NON_CRYPTO = new Set(('XAU,XAG,XPT,XPD,PAXG,XAUT,NVDA,NVDAUSDT,SOXL,SOXS,SNDK,MU,TSLA,AAPL,MSFT,GOOGL,AMZN,AMD,INTC,PLTR,MSTR,CRCL,HOOD,QQQ,SPY,TQQQ,SQQQ,MSTU,MSTZ,NVDU,NVDD,TSLL,TSLQ,CONL,BITX,IBIT,ETHA,GLD,SLV,USO,NFLX,BABA,ORCL,'
  + (process.env.EXCLUDE_SYMBOLS || '')).split(',').map(x => x.trim().toUpperCase()).filter(Boolean));
const baseOf = sym => sym.replace(/USDT$/, '');
let extraExclude = new Set();
function setExclude(str) { extraExclude = new Set(String(str || '').split(',').map(x => x.trim().toUpperCase().replace(/USDT$/, '')).filter(Boolean)); }
setExclude(CONFIG.excludeSymbols);
const isNonCrypto = sym => { const b = baseOf(sym); return NON_CRYPTO.has(b) || extraExclude.has(b); };

function aggregateTickers(rows) {
  const groups = new Map();
  for (const r of rows) {
    if (r.quoteVolume < CONFIG.minQuoteVolumeUsd) continue;
    if (isNonCrypto(r.symbol)) continue;
    if (!groups.has(r.symbol)) groups.set(r.symbol, []);
    groups.get(r.symbol).push(r);
  }
  const out = [];
  for (const [symbol, rs] of groups) {
    const prices = rs.map(x => x.price);
    const price = median(prices);
    const volume = rs.reduce((s, x) => s + x.quoteVolume, 0);
    const change = mean(rs.map(x => x.change24h));
    const deviation = price ? (Math.max(...prices) - Math.min(...prices)) / price * 100 : 0;
    out.push({
      symbol, price, change24h: change, quoteVolumeUsd: volume,
      exchangeCount: rs.length, exchanges: rs.map(x => x.exchange),
      exchangePrices: Object.fromEntries(rs.map(x => [x.exchange, x.price])),
      priceDeviationPct: deviation, high24h: Math.max(...rs.map(x => x.high24h)),
      low24h: Math.min(...rs.map(x => x.low24h)), updatedAt: Date.now()
    });
  }
  return out.sort((a, b) => b.quoteVolumeUsd - a.quoteVolumeUsd).slice(0, CONFIG.maxMarkets);
}

// ---------- Detailed public market data adapters ----------
async function fetchBinanceDetail(symbol) {
  const s = symbol;
  const base = 'https://fapi.binance.com';
  const urls = [
    `${base}/fapi/v1/aggTrades?symbol=${s}&limit=100`,
    `${base}/fapi/v1/depth?symbol=${s}&limit=100`,
    `${base}/fapi/v1/openInterest?symbol=${s}`,
    `${base}/fapi/v1/premiumIndex?symbol=${s}`,
    `${base}/fapi/v1/klines?symbol=${s}&interval=5m&limit=60`
  ];
  const [trades, book, oi, premium, klines] = await Promise.all(urls.map((u, i) => getJsonSafe(u, `Binance detail ${i}`)));
  return { exchange: 'Binance', trades, book, oi, premium, klines };
}

async function fetchBybitDetail(symbol) {
  const base = 'https://api.bybit.com/v5/market';
  const urls = [
    `${base}/recent-trade?category=linear&symbol=${symbol}&limit=100`,
    `${base}/orderbook?category=linear&symbol=${symbol}&limit=50`,
    `${base}/open-interest?category=linear&symbol=${symbol}&intervalTime=5min&limit=2`,
    `${base}/tickers?category=linear&symbol=${symbol}`,
    `${base}/kline?category=linear&symbol=${symbol}&interval=5&limit=60`
  ];
  const [trades, book, oi, ticker, klines] = await Promise.all(urls.map((u, i) => getJsonSafe(u, `Bybit detail ${i}`)));
  return { exchange: 'Bybit', trades, book, oi, ticker, klines };
}

async function loadOkxContracts() {
  if (Date.now() - okxContracts.loadedAt < 6 * 3600_000 && okxContracts.map.size) return;
  const d = await getJsonSafe('https://www.okx.com/api/v5/public/instruments?instType=SWAP', 'OKX instruments');
  if (d && d.code === '0' && Array.isArray(d.data)) {
    for (const i of d.data) okxContracts.map.set(i.instId, n(i.ctVal) * (n(i.ctMult) || 1) || 1);
    okxContracts.loadedAt = Date.now();
  }
}

async function fetchOKXDetail(symbol) {
  await loadOkxContracts();
  const inst = symbol.replace('USDT', '-USDT-SWAP');
  const ctVal = okxContracts.map.get(inst) || 1;
  const base = 'https://www.okx.com/api/v5/market';
  const urls = [
    `${base}/trades?instId=${inst}&limit=100`,
    `${base}/books?instId=${inst}&sz=50`,
    `https://www.okx.com/api/v5/public/open-interest?instType=SWAP&instId=${inst}`,
    `https://www.okx.com/api/v5/public/funding-rate?instId=${inst}`,
    `${base}/candles?instId=${inst}&bar=5m&limit=60`
  ];
  const [trades, book, oi, funding, klines] = await Promise.all(urls.map((u, i) => getJsonSafe(u, `OKX detail ${i}`)));
  return { exchange: 'OKX', ctVal, trades, book, oi, funding, klines };
}

async function fetchBitgetDetail(symbol) {
  const base = 'https://api.bitget.com/api/v2/mix/market';
  const urls = [
    `${base}/fills?productType=USDT-FUTURES&symbol=${symbol}&limit=100`,
    `${base}/depth?productType=USDT-FUTURES&symbol=${symbol}&limit=50`,
    `https://api.bitget.com/api/v2/mix/market/open-interest?productType=USDT-FUTURES&symbol=${symbol}`,
    `${base}/current-fund-rate?productType=USDT-FUTURES&symbol=${symbol}`,
    `${base}/candles?productType=USDT-FUTURES&symbol=${symbol}&granularity=5m&limit=60`
  ];
  const [trades, book, oi, funding, klines] = await Promise.all(urls.map((u, i) => getJsonSafe(u, `Bitget detail ${i}`)));
  return { exchange: 'Bitget', trades, book, oi, funding, klines };
}

const detailFetchers = {
  Binance: fetchBinanceDetail,
  Bybit: fetchBybitDetail,
  OKX: fetchOKXDetail,
  Bitget: fetchBitgetDetail
};

function unwrap(data, exchange, key) {
  if (!data || data.__error) return [];
  if (exchange === 'Binance') return Array.isArray(data) ? data : [];
  if (exchange === 'Bybit') return data.result?.[key] || [];
  if (exchange === 'OKX') return data.data || [];
  if (exchange === 'Bitget') return data.data || [];
  return [];
}

function parseTradeRows(detail) {
  const ex = detail.exchange;
  const raw = unwrap(detail.trades, ex, 'list');
  return raw.map(t => {
    let price = 0, qty = 0, side = '', ts = Date.now();
    if (ex === 'Binance') { price = n(t.p); qty = n(t.q); side = t.m ? 'sell' : 'buy'; ts = n(t.T); }
    if (ex === 'Bybit') { price = n(t.price); qty = n(t.size); side = String(t.side || '').toLowerCase(); ts = n(t.time); }
    if (ex === 'OKX') { price = n(t.px); qty = n(t.sz) * (detail.ctVal || 1); side = String(t.side || '').toLowerCase(); ts = n(t.ts); }
    if (ex === 'Bitget') { price = n(t.price); qty = n(t.size); side = String(t.side || t.sideFlag || '').toLowerCase(); ts = n(t.ts); }
    return { price, qty, usd: price * qty, side: side.includes('buy') ? 'buy' : side.includes('sell') ? 'sell' : 'unknown', ts };
  }).filter(t => t.price > 0 && t.usd > 0);
}

function parseBook(detail) {
  const ex = detail.exchange;
  let bids = [], asks = [];
  if (ex === 'Binance') { bids = detail.book?.bids || []; asks = detail.book?.asks || []; }
  if (ex === 'Bybit') { bids = detail.book?.result?.b || []; asks = detail.book?.result?.a || []; }
  if (ex === 'OKX') { bids = detail.book?.data?.[0]?.bids || []; asks = detail.book?.data?.[0]?.asks || []; }
  if (ex === 'Bitget') { bids = detail.book?.data?.bids || []; asks = detail.book?.data?.asks || []; }
  const mult = ex === 'OKX' ? (detail.ctVal || 1) : 1; // OKX sizes are in contracts
  const norm = a => a.map(x => ({ price: n(x[0]), qty: n(x[1]) * mult, usd: n(x[0]) * n(x[1]) * mult }))
    .filter(x => x.price > 0 && x.qty > 0);
  return { bids: norm(bids), asks: norm(asks) };
}

// Always returns candles oldest -> newest (sorted by timestamp; exchanges differ in native order).
// By default the still-forming last candle is dropped (includeOpen=false).
function parseKlines(detail, includeOpen = false, barMs = 300000) {
  const ex = detail.exchange;
  let rows = [];
  if (ex === 'Binance') rows = detail.klines || [];
  if (ex === 'Bybit') rows = detail.klines?.result?.list || [];
  if (ex === 'OKX') rows = detail.klines?.data || [];
  if (ex === 'Bitget') rows = detail.klines?.data || [];
  if (!Array.isArray(rows)) rows = [];
  return rows.map(k => {
    if (ex === 'Binance') return { time:n(k[0]), open:n(k[1]), high:n(k[2]), low:n(k[3]), close:n(k[4]), volume:n(k[5]), quoteVolume:n(k[7]) };
    if (ex === 'Bybit') return { time:n(k[0]), open:n(k[1]), high:n(k[2]), low:n(k[3]), close:n(k[4]), volume:n(k[5]), quoteVolume:n(k[6]) };
    if (ex === 'OKX') return { time:n(k[0]), open:n(k[1]), high:n(k[2]), low:n(k[3]), close:n(k[4]), volume:n(k[5]), quoteVolume:n(k[7]) };
    return { time:n(k[0]), open:n(k[1]), high:n(k[2]), low:n(k[3]), close:n(k[4]), volume:n(k[5]), quoteVolume:n(k[6]) };
  }).filter(k => k.close > 0 && k.time > 0)
    .sort((a, b) => a.time - b.time)
    .filter(k => includeOpen || k.time + barMs <= Date.now());
}

function parseOpenInterest(detail) {
  const ex = detail.exchange;
  if (ex === 'Binance') return n(detail.oi?.openInterest);
  if (ex === 'Bybit') return n(detail.oi?.result?.list?.[0]?.openInterest);
  if (ex === 'OKX') return n(detail.oi?.data?.[0]?.oiCcy) || n(detail.oi?.data?.[0]?.oi) * (detail.ctVal || 1);
  return n(detail.oi?.data?.openInterestList?.[0]?.size || detail.oi?.data?.openInterest);
}

function parseFunding(detail) {
  const ex = detail.exchange;
  if (ex === 'Binance') return n(detail.premium?.lastFundingRate);
  if (ex === 'Bybit') return n(detail.ticker?.result?.list?.[0]?.fundingRate);
  if (ex === 'OKX') return n(detail.funding?.data?.[0]?.fundingRate);
  return n(detail.funding?.data?.[0]?.fundingRate || detail.funding?.data?.fundingRate);
}

function parseLiquidations(detail) {
  // Exchange public liquidation endpoints have different availability and schemas.
  // This V2 deliberately does not fabricate liquidation events from price/OI changes.
  return { available: false, count: 0, buyUsd: 0, sellUsd: 0, note: 'لا يوجد تدفق تصفيات موحد متاح من هذا المصدر في هذه الدورة' };
}

// ---------- ENGINE 1: WHALE RADAR ----------
function whaleRadar(trades, quoteVolumeUsd) {
  if (!trades.length) return { score:0, bias:'unknown', largeTrades:0, buyUsd:0, sellUsd:0, largestUsd:0, note:'بيانات الصفقات غير متاحة' };
  const sizes = trades.map(t => t.usd);
  const typical = median(sizes);
  // Absolute floor scales with the coin's size: a flat $25k is invisible on small coins (the ones we hunt).
  const floor = quoteVolumeUsd > 0 ? clamp(quoteVolumeUsd * 0.0005, 4000, 25000) : 25000;
  const threshold = Math.max(typical * 8, floor);
  const large = trades.filter(t => t.usd >= threshold);
  const buyUsd = large.filter(t => t.side === 'buy').reduce((s,t)=>s+t.usd,0);
  const sellUsd = large.filter(t => t.side === 'sell').reduce((s,t)=>s+t.usd,0);
  const total = buyUsd + sellUsd;
  const imbalance = total ? (buyUsd - sellUsd) / total : 0;
  const score = clamp(Math.round((large.length * 5) + Math.abs(imbalance) * 45 + Math.log10(Math.max(total,1))*4 - 12), 0, 100);
  return {
    score, bias: imbalance > 0.18 ? 'buy' : imbalance < -0.18 ? 'sell' : 'mixed',
    largeTrades: large.length, buyUsd: round(buyUsd,0), sellUsd: round(sellUsd,0),
    largestUsd: round(Math.max(0,...large.map(t=>t.usd)),0),
    thresholdUsd: round(threshold,0),
    note: 'رصد صفقات كبيرة نسبياً؛ لا يحدد هوية منفذها'
  };
}

// ---------- ENGINE 2: LIQUIDITY INTELLIGENCE ----------
function liquidityEngine(book) {
  const bidUsd = book.bids.reduce((s,x)=>s+x.usd,0);
  const askUsd = book.asks.reduce((s,x)=>s+x.usd,0);
  const total = bidUsd + askUsd;
  const imbalance = total ? (bidUsd - askUsd) / total : 0;
  const bidWall = Math.max(0,...book.bids.map(x=>x.usd));
  const askWall = Math.max(0,...book.asks.map(x=>x.usd));
  const score = clamp(Math.round(Math.abs(imbalance)*85 + (bidWall+askWall > 100000 ? 10 : 0)),0,100);
  return {
    score, bias: imbalance > 0.12 ? 'buy' : imbalance < -0.12 ? 'sell' : 'balanced',
    imbalance: round(imbalance*100,2), bidDepthUsd: round(bidUsd,0),
    askDepthUsd: round(askUsd,0), largestBidWallUsd: round(bidWall,0),
    largestAskWallUsd: round(askWall,0),
    note: 'لقطة دفتر أوامر لحظية؛ الجدران قد تُلغى ولا تثبت نية السوق'
  };
}

// ---------- ENGINE 3: ACCUMULATION / DISTRIBUTION ----------
function accumulationEngine(candles, trades) {
  if (candles.length < 12) return { score:0, phase:'unknown', bias:'unknown', note:'شموع غير كافية' };
  const recent = candles.slice(-12);
  const older = candles.slice(-36,-12);
  const range = a => {
    const hi = Math.max(...a.map(x=>x.high)), lo = Math.min(...a.map(x=>x.low));
    return lo ? (hi-lo)/lo*100 : 0;
  };
  const recentRange = range(recent);
  const oldRange = older.length ? range(older) : recentRange;
  const recentVol = mean(recent.map(x=>x.quoteVolume || x.volume));
  const oldVol = older.length ? mean(older.map(x=>x.quoteVolume || x.volume)) : recentVol;
  const priceChange = pct(recent[recent.length-1].close, recent[0].open);
  const buy = trades.filter(t=>t.side==='buy').reduce((s,t)=>s+t.usd,0);
  const sell = trades.filter(t=>t.side==='sell').reduce((s,t)=>s+t.usd,0);
  const flow = buy+sell ? (buy-sell)/(buy+sell) : 0;
  const compression = oldRange > 0 ? clamp((1-recentRange/oldRange)*100,0,100) : 0;
  const absorption = Math.abs(priceChange) < 0.45 && recentVol > oldVol*1.15 ? 30 : 0;
  const score = clamp(Math.round(compression*0.35 + Math.abs(flow)*45 + absorption),0,100);
  const bias = flow > 0.12 ? 'buy' : flow < -0.12 ? 'sell' : 'neutral';
  let phase = 'neutral';
  if (score >= 55 && bias === 'buy') phase = 'possible_accumulation';
  if (score >= 55 && bias === 'sell') phase = 'possible_distribution';
  return { score, phase, bias, priceChangePct:round(priceChange,2), compression:round(compression,1), volumeRatio:round(oldVol?recentVol/oldVol:0,2), flowImbalance:round(flow*100,2), note:'استدلال احتمالي من السعر والحجم والتدفق، وليس إثباتاً للتجميع' };
}

// ---------- ENGINE 4: LIQUIDATION HUNTER ----------
function liquidationHunter(oi, funding, previousFunding, priceChange, liquidationData) {
  const fundingExtreme = Math.abs(funding) > 0.0008;
  const fundingScore = clamp(Math.abs(funding)*50000,0,35);
  const oiKnown = oi > 0;
  const oiDelta = previousFunding?.oi ? pct(oi, previousFunding.oi) : 0;
  const oiScore = clamp(Math.abs(oiDelta)*8,0,30);
  const squeezeContext = (funding > 0.0008 && priceChange < -0.5) ? 'crowded_longs_risk' :
    (funding < -0.0008 && priceChange > 0.5) ? 'crowded_shorts_risk' : 'none';
  const score = clamp(Math.round(fundingScore + oiScore + (fundingExtreme?15:0)),0,100);
  return {
    score, fundingRate: funding, openInterest: oi, openInterestChangePct: round(oiDelta,2),
    squeezeContext, liquidationFeedAvailable: liquidationData.available,
    liquidationEvents: liquidationData.count,
    note: liquidationData.note + (oiKnown ? '' : '؛ بيانات OI غير متاحة')
  };
}

// ---------- ENGINE 5: SNIPER ENTRY ----------
function atr(candles, period=14) {
  if (candles.length < 2) return 0;
  const rows = candles.slice(-period-1);
  const trs = [];
  for (let i=1;i<rows.length;i++) {
    const c=rows[i], p=rows[i-1];
    trs.push(Math.max(c.high-c.low,Math.abs(c.high-p.close),Math.abs(c.low-p.close)));
  }
  return mean(trs);
}
function sniperEntry(candles, ticker, evidence) {
  if (candles.length < 25) return { valid:false, reason:'بيانات شموع غير كافية' };
  const last = candles[candles.length-1];
  const prior = candles.slice(-21,-1);
  const resistance = Math.max(...prior.map(x=>x.high));
  const support = Math.min(...prior.map(x=>x.low));
  const a = atr(candles,14);
  const momentum = pct(last.close, candles[candles.length-4].close);
  const volumeAvg = mean(prior.slice(-10).map(x=>x.quoteVolume || x.volume));
  const volumeNow = last.quoteVolume || last.volume;
  const volumeRatio = volumeAvg ? volumeNow/volumeAvg : 0;
  const longConfirm = last.close > resistance && volumeRatio >= 1.15 && momentum > 0.15;
  const shortConfirm = last.close < support && volumeRatio >= 1.15 && momentum < -0.15;
  const retestLong = last.low <= resistance*1.003 && last.close > resistance && momentum > 0;
  const retestShort = last.high >= support*0.997 && last.close < support && momentum < 0;
  let side = longConfirm || retestLong ? 'LONG' : shortConfirm || retestShort ? 'SHORT' : 'WAIT';
  if (side === 'WAIT') return { valid:false, reason:'لا يوجد اختراق أو إعادة اختبار مؤكدة', momentumPct:round(momentum,2), volumeRatio:round(volumeRatio,2), support, resistance };
  const entry = ticker.price || last.close;
  const stopDistance = Math.max(a*1.35, entry*CONFIG.paper.minStopPct/100);
  const stop = side==='LONG' ? entry-stopDistance : entry+stopDistance;
  const risk = Math.abs(entry-stop);
  const targets = side==='LONG'
    ? [entry+risk*1.5, entry+risk*2.2, entry+risk*3]
    : [entry-risk*1.5, entry-risk*2.2, entry-risk*3];
  return {
    valid:true, side, entry:round(entry,8), stop:round(stop,8),
    targets:targets.map(x=>round(x,8)), atr:round(a,8),
    riskPct:round(risk/entry*100,2), momentumPct:round(momentum,2),
    volumeRatio:round(volumeRatio,2), support:round(support,8), resistance:round(resistance,8),
    setup: longConfirm||shortConfirm ? 'breakout' : 'retest'
  };
}

// ---------- ENGINE 6: ADAPTIVE BRAIN ----------
function adaptiveBrain(parts, ticker) {
  const scores = [
    ['whale', parts.whale.score, 0.20, parts.whale.bias],
    ['liquidity', parts.liquidity.score, 0.20, parts.liquidity.bias],
    ['accumulation', parts.accumulation.score, 0.15, parts.accumulation.bias],
    ['liquidation', parts.liquidation.score, 0.15, parts.liquidation.squeezeContext],
    ['priceConfirmation', parts.entry.valid ? 85 : 20, 0.20, parts.entry.side],
    ['marketContext', clamp(50+Math.abs(ticker.change24h)*2,0,100), 0.10, ticker.change24h>=0?'buy':'sell']
  ];
  const weighted = scores.reduce((s,x)=>s+x[1]*x[2],0);
  const votes = { buy:0, sell:0 };
  for (const [name,score,weight,bias] of scores) {
    if (bias==='buy' || bias==='LONG' || bias==='possible_accumulation') votes.buy += score*weight;
    if (bias==='sell' || bias==='SHORT' || bias==='possible_distribution') votes.sell += score*weight;
    if (bias==='crowded_longs_risk') votes.sell += score*weight*0.6;
    if (bias==='crowded_shorts_risk') votes.buy += score*weight*0.6;
  }
  const regime = Math.abs(ticker.change24h)>10 ? 'high_volatility' :
    Math.abs(ticker.change24h)>1.2 ? 'trending' : 'range_or_low_momentum';
  const direction = votes.buy>votes.sell*1.12 ? 'LONG' : votes.sell>votes.buy*1.12 ? 'SHORT' : 'NEUTRAL';
  const agreement = Math.max(votes.buy,votes.sell);
  const finalScore = clamp(Math.round(weighted*0.72 + agreement*0.28),0,100);
  const dataQuality = [parts.whale.score>0, parts.liquidity.score>0, parts.accumulation.score>0, parts.entry.valid].filter(Boolean).length;
  const eligible = parts.entry.valid && direction===parts.entry.side &&
    finalScore >= CONFIG.paper.minScore && dataQuality >= 3 && regime !== 'high_volatility';
  return {
    score:finalScore, direction, regime, eligible,
    decision:eligible?'PAPER_SIGNAL':'WAIT',
    dataQuality, evidence: scores.map(x=>({engine:x[0],score:Math.round(x[1]),weight:x[2]})),
    reason: eligible ? 'توافق المحركات مع تأكيد فني' : 'الأدلة أو التأكيد أو جودة البيانات غير كافية'
  };
}

// ---------- PAPER PORTFOLIO ----------
function markToMarket() {
  let unrealized = 0;
  for (const p of state.openPositions) {
    const m = state.markets.find(x=>x.symbol===p.symbol);
    if (m && m.price) p.markPrice = m.price;   // else keep the last price from the candle check
    const px = p.markPrice;
    const raw = p.side==='LONG' ? (px-p.entry)*p.qty : (p.entry-px)*p.qty;
    // Entry fee was already deducted from balance at open, so only the estimated exit fee is subtracted here.
    p.unrealizedPnl = raw - (px*p.qty*CONFIG.paper.feeRate);
    unrealized += p.unrealizedPnl;
  }
  state.paper.unrealizedPnl = round(unrealized,4);
  state.paper.equity = round(state.paper.balance+unrealized,4);
}

function openPaperPosition(signal) {
  if (!signal || !signal.entry || state.openPositions.length >= CONFIG.paper.maxOpenPositions) return false;
  if (state.openPositions.some(p=>p.symbol===signal.symbol)) return false;
  { const lc = lastCloseAt.get(signal.symbol); if (lc && Date.now() - lc < CONFIG.paper.reentryCooldownMin * 60000) return false; }
  const now = Date.now();
  if (now-(lastTradeAt.get(signal.symbol)||0) < 20*60_000) return false;
  // Daily loss cap (UTC day), measured on realized net PnL of closed paper trades.
  const dayStart = new Date().setUTCHours(0,0,0,0);
  const lossToday = state.closedPositions.filter(x=>x.closedAt>=dayStart).reduce((s,x)=>s+x.netPnl,0);
  if (lossToday <= -(state.paper.startingBalance*CONFIG.paper.maxDailyLossPct/100)) return false;
  const entry = signal.entry.entry;
  const stop = signal.entry.stop;
  const riskPerUnit = Math.abs(entry-stop);
  if (!riskPerUnit) return false;
  const riskBudget = state.paper.equity * CONFIG.paper.riskPct/100;
  const qtyByRisk = riskBudget/riskPerUnit;
  const notionalCap = state.paper.equity*CONFIG.paper.maxLeverage;
  const qty = Math.min(qtyByRisk,notionalCap/entry);
  const fee = entry*qty*CONFIG.paper.feeRate;
  const slippage = entry*CONFIG.paper.slippageBps/10000;
  const fill = signal.side==='LONG' ? entry+slippage : entry-slippage;
  const p = {
    id:`PS-${now}-${signal.symbol}`, symbol:signal.symbol, side:signal.side,
    entry:round(fill,8), signalEntry:entry, stop, targets:signal.entry.targets,
    qty:round(qty,8), notional:round(qty*fill,2), leverage:CONFIG.paper.maxLeverage,
    score:signal.score, openedAt:now, checkFrom:now, exchanges:signal.exchanges||[], markPrice:fill, entryFee:fee,
    unrealizedPnl:0, targetHit:0, status:'OPEN'
  };
  state.paper.balance -= fee;
  state.paper.feesPaid += fee;
  state.openPositions.unshift(p);
  lastTradeAt.set(signal.symbol,now);
  logLine({ type:'paper_open', id:p.id, symbol:p.symbol, side:p.side, entry:p.entry, stop:p.stop, targets:p.targets, qty:p.qty, notional:p.notional, score:p.score });
  return true;
}

const lastCloseAt = new Map(); // symbol -> ms
function closePaperPosition(p, exitPrice, reason) {
  lastCloseAt.set(p.symbol, Date.now());
  const slippage = exitPrice*CONFIG.paper.slippageBps/10000;
  const fill = p.side==='LONG' ? exitPrice-slippage : exitPrice+slippage;
  const gross = p.side==='LONG' ? (fill-p.entry)*p.qty : (p.entry-fill)*p.qty;
  const exitFee = fill*p.qty*CONFIG.paper.feeRate;
  const net = gross-p.entryFee-exitFee;
  state.paper.balance += gross-exitFee;
  state.paper.realizedPnl += net;
  state.paper.feesPaid += exitFee;
  p.exit=round(fill,8); p.grossPnl=round(gross,4); p.netPnl=round(net,4);
  p.exitFee=exitFee; p.closedAt=Date.now(); p.closeReason=reason; p.status='CLOSED';
  state.closedPositions.unshift(p);
  state.openPositions=state.openPositions.filter(x=>x.id!==p.id);
  logLine({ type:'paper_close', id:p.id, symbol:p.symbol, side:p.side, entry:p.entry, exit:p.exit, reason:reason, netPnl:p.netPnl, targetHit:p.targetHit });
}

function klineUrl1m(ex, s) {
  if (ex === 'Binance') return `https://fapi.binance.com/fapi/v1/klines?symbol=${s}&interval=1m&limit=15`;
  if (ex === 'Bybit') return `https://api.bybit.com/v5/market/kline?category=linear&symbol=${s}&interval=1&limit=15`;
  if (ex === 'OKX') return `https://www.okx.com/api/v5/market/candles?instId=${s.replace('USDT','-USDT-SWAP')}&bar=1m&limit=15`;
  return `https://api.bitget.com/api/v2/mix/market/candles?productType=USDT-FUTURES&symbol=${s}&granularity=1m&limit=15`;
}

// High/low seen since the last check, from 1-minute candles (catches wicks that 30s polling would miss).
async function fetchRange(p) {
  const from = Math.ceil(p.checkFrom / 60000) * 60000;
  for (const ex of (p.exchanges.length ? p.exchanges : EXCHANGES)) {
    const data = await getJsonSafe(klineUrl1m(ex, p.symbol), `${ex} 1m ${p.symbol}`);
    const candles = parseKlines({ exchange: ex, klines: data }, true, 60000);
    if (!candles.length) continue;
    const last = candles[candles.length - 1];
    const recent = candles.filter(c => c.time >= from);
    return {
      hi: recent.length ? Math.max(...recent.map(c => c.high)) : last.close,
      lo: recent.length ? Math.min(...recent.map(c => c.low)) : last.close,
      last: last.close
    };
  }
  return null;
}

async function managePaperPositions() {
  for (const p of [...state.openPositions]) {
    const isLong = p.side === 'LONG';
    let hi, lo, price;
    const r = await fetchRange(p);
    if (r) { hi = r.hi; lo = r.lo; price = r.last; }
    else {
      const m = state.markets.find(x => x.symbol === p.symbol);
      if (!m || !m.price) continue;
      price = hi = lo = m.price;
    }
    hi = Math.max(hi, price); lo = Math.min(lo, price);
    p.markPrice = price;
    p.checkFrom = Date.now();

    // Conservative ordering: if stop and target fall in the same window, the stop is assumed to hit first.
    if (isLong ? lo <= p.stop : hi >= p.stop) {
      // If the market already gapped through the stop, fill at the (worse) current price.
      const exit = isLong ? Math.min(p.stop, price) : Math.max(p.stop, price);
      closePaperPosition(p, exit, p.targetHit >= 1 ? (isLong ? p.stop > p.entry * (1 + 2 * CONFIG.paper.feeRate) * 1.0000001 : p.stop < p.entry * (1 - 2 * CONFIG.paper.feeRate) * 0.9999999) ? 'STOP_TRAIL' : 'STOP_BREAKEVEN' : 'STOP_LOSS');
      continue;
    }
    while (p.targets[p.targetHit] && (isLong ? hi >= p.targets[p.targetHit] : lo <= p.targets[p.targetHit])) {
      const target = p.targets[p.targetHit];
      p.targetHit++;
      p.lastTargetHitAt = Date.now();
      if (p.targetHit >= p.targets.length) { closePaperPosition(p, target, 'TAKE_PROFIT_3'); break; }
      const mode = CONFIG.paper.trailMode, fees = 2 * CONFIG.paper.feeRate;
      const be = isLong ? p.entry * (1 + fees) : p.entry * (1 - fees);
      // The new stop is only checked from the next window on.
      if (mode === 1) p.stop = target;
      else if (mode === 2) p.stop = p.targetHit === 1 ? be : p.targets[p.targetHit - 2];
      else if (p.targetHit === 1) p.stop = be;
    }
  }
  markToMarket();
}

// ---------- SIGNAL / OUTCOME LOGGING (for calibrating weights and thresholds) ----------
function trackCandidate(a, eligible) {
  const side = a.entry.side;
  const key = `${a.symbol}:${side}:cand`;
  if (Date.now() - (lastSignalAt.get(key) || 0) < 15 * 60_000) return;
  lastSignalAt.set(key, Date.now());
  const rec = {
    id: `CAND-${Date.now()}-${a.symbol}`, symbol: a.symbol, side, eligible,
    at: Date.now(), price: a.price, score: a.brain.score, regime: a.brain.regime,
    engines: { whale: a.whale.score, liquidity: a.liquidity.score, accumulation: a.accumulation.score, liquidation: a.liquidation.score },
    returns: {}
  };
  { // features for later analysis (what actually predicts outcomes)
    const d = engineDirs(a), ev = Object.fromEntries((a.brain.evidence || []).map(x => [x.engine, x.score]));
    let agree = 0, oppose = 0;
    for (const k of Object.keys(d)) { const sc = k === 'price' ? ev.priceConfirmation : k === 'context' ? ev.marketContext : ev[k]; if (!d[k] || !(sc >= 35)) continue; if (d[k] === side) agree++; else oppose++; }
    rec.f = { dirs: d, agree, oppose, btc: btcTrend(), surge: a.scan && a.scan.surge != null ? a.scan.surge : null, scan: a.scan ? a.scan.kind : null,
      whaleTrades: a.whale.largeTrades, buyUsd: Math.round(a.whale.buyUsd || 0), sellUsd: Math.round(a.whale.sellUsd || 0), stopPct: a.entry && a.entry.valid ? round(Math.abs(a.entry.entry - a.entry.stop) / a.entry.entry * 100, 2) : null };
    rec.maxFav = 0; rec.maxAdv = 0;
  }
  pendingOutcomes.push(rec);
  logLine({ type: 'candidate', ...rec });
}

// Per-engine direction at signal time, relative to nothing: 'LONG' / 'SHORT' / null (neutral). Mirrors the dashboard logic.
function engineDirs(a) {
  const m = state.markets.find(x => x.symbol === a.symbol);
  const b = x => x === 'buy' ? 'LONG' : x === 'sell' ? 'SHORT' : null;
  const sq = a.liquidation.squeezeContext;
  return {
    whale: b(a.whale.bias), liquidity: b(a.liquidity.bias), accumulation: b(a.accumulation.bias),
    liquidation: sq === 'crowded_shorts_risk' ? 'LONG' : sq === 'crowded_longs_risk' ? 'SHORT' : null,
    price: a.entry && a.entry.valid ? a.entry.side : null,
    context: m ? (m.change24h >= 0 ? 'LONG' : 'SHORT') : null
  };
}
function btcTrend() {
  const s = history.get('BTCUSDT') || [], m = state.markets.find(x => x.symbol === 'BTCUSDT');
  if (!s.length || !m) return null;
  const now = Date.now(); let ref = null;
  for (const x of s) { if (now - x.at <= 65 * 60000) { ref = x; break; } }
  return { chg24h: round(m.change24h, 2), chg1h: ref && now - ref.at >= 30 * 60000 ? round(pct(m.price, ref.price), 2) : null };
}
function updateOutcomes() {
  const now = Date.now();
  for (const rec of [...pendingOutcomes]) {
    const m = state.markets.find(x => x.symbol === rec.symbol);
    if (!m) continue;
    for (const min of CONFIG.outcomeChecksMin) {
      if (rec.returns[min] === undefined && now - rec.at >= min * 60_000) {
        const raw = pct(m.price, rec.price);
        rec.returns[min] = round(rec.side === 'LONG' ? raw : -raw, 3); // % in the signal's direction, before costs
      }
    }
    { const cur = pct(m.price, rec.price) * (rec.side === 'LONG' ? 1 : -1); // best / worst excursion so far
      if (cur > rec.maxFav) rec.maxFav = round(cur, 3); if (cur < rec.maxAdv) rec.maxAdv = round(cur, 3); }
    if (CONFIG.outcomeChecksMin.every(min => rec.returns[min] !== undefined)) {
      pendingOutcomes.splice(pendingOutcomes.indexOf(rec), 1);
      outcomes.unshift(rec);
      logLine({ type: 'outcome', id: rec.id, symbol: rec.symbol, side: rec.side, eligible: rec.eligible, score: rec.score, returns: rec.returns, maxFav: rec.maxFav, maxAdv: rec.maxAdv, f: rec.f });
    }
  }
  outcomes.length = Math.min(outcomes.length, 500);
}

function outcomeSummary() {
  const grp = flag => {
    const rows = outcomes.filter(o => o.eligible === flag);
    const stat = min => {
      const v = rows.map(o => o.returns[min]).filter(Number.isFinite);
      return { n: v.length, avgPct: round(mean(v), 3), winRate: v.length ? round(v.filter(x => x > 0).length / v.length * 100, 1) : 0 };
    };
    return Object.fromEntries(CONFIG.outcomeChecksMin.map(m => [`${m}m`, stat(m)]));
  };
  return { note: 'Returns are in % along the signal direction, before fees/slippage (~0.2% round trip).', eligible: grp(true), nearMiss: grp(false), pending: pendingOutcomes.length };
}

// ---------- ANALYSIS PIPELINE ----------
async function analyzeSymbol(ticker) {
  // Deterministic venue order (Binance, Bybit, OKX, Bitget) so series/OI stay comparable between cycles.
  const available = EXCHANGES.filter(x=>ticker.exchanges.includes(x) && detailFetchers[x]);
  const selected = available.slice(0,2); // two independent venues reduce API pressure
  const details = [];
  for (const ex of selected) {
    try { details.push(await detailFetchers[ex](ticker.symbol)); }
    catch (e) { state.errors.unshift({exchange:ex,symbol:ticker.symbol,message:String(e.message||e),time:Date.now()}); }
    await sleep(CONFIG.requestGapMs);
  }
  if (!details.length) return null;

  const trades = details.flatMap(parseTradeRows);
  const books = details.map(parseBook);
  const book = {
    bids:books.flatMap(x=>x.bids), asks:books.flatMap(x=>x.asks)
  };
  const candles = details.map(d=>parseKlines(d)).sort((a,b)=>b.length-a.length)[0] || [];
  const oiValues=details.map(parseOpenInterest).filter(x=>x>0);
  const fundingValues=details.map(parseFunding).filter(Number.isFinite);
  const oi=median(oiValues);
  const funding=mean(fundingValues);
  const previous=fundingPrevious.get(ticker.symbol)||{};
  const prior=history.get(ticker.symbol)||[];
  const previousPrice=prior.length?prior[prior.length-1].price:ticker.price;
  const shortPriceChange=pct(ticker.price,previousPrice);
  const whale=whaleRadar(trades, ticker.quoteVolumeUsd);
  const liquidity=liquidityEngine(book);
  const accumulation=accumulationEngine(candles,trades);
  const liquidation=liquidationHunter(oi,funding,previous,shortPriceChange,parseLiquidations({}));
  const entry=sniperEntry(candles,ticker,{whale,liquidity,accumulation,liquidation});
  const brain=adaptiveBrain({whale,liquidity,accumulation,liquidation,entry},ticker);
  if (oi>0 || funding!==0) fundingPrevious.set(ticker.symbol,{oi,funding});
  const result={
    symbol:ticker.symbol, price:ticker.price, exchanges:ticker.exchanges,
    updatedAt:Date.now(), whale, liquidity, accumulation, liquidation, entry, brain
  };
  const series=history.get(ticker.symbol)||[];
  series.push({at:Date.now(),price:ticker.price,score:brain.score});
  history.set(ticker.symbol,series.slice(-120));
  return result;
}

function registerSignals(analyses) {
  const signals=[];
  for (const a of analyses.filter(Boolean)) {
    if (a.entry.valid && a.brain.score >= CONFIG.nearMissScore) trackCandidate(a, !!a.brain.eligible);
    if (!a.brain.eligible || !a.entry.valid) continue;
    const key=`${a.symbol}:${a.entry.side}`;
    const last=lastSignalAt.get(key)||0;
    if (Date.now()-last<15*60_000) continue;
    lastSignalAt.set(key,Date.now());
    const s={
      id:`SIG-${Date.now()}-${a.symbol}`, symbol:a.symbol, side:a.entry.side,
      score:a.brain.score, price:a.price, entry:a.entry, brain:a.brain,
      evidence:{whale:a.whale,liquidity:a.liquidity,accumulation:a.accumulation,liquidation:a.liquidation},
      exchanges:a.exchanges, createdAt:Date.now(), status:'PAPER_CANDIDATE'
    };
    signals.unshift(s);
    state.alerts.unshift({
      id:s.id,symbol:s.symbol,side:s.side,score:s.score,price:s.price,
      time:s.createdAt,message:'إشارة محاكاة بعد توافق المحركات؛ ليست دليلاً على دخول صانع سوق.'
    });
    openPaperPosition(s);
  }
  state.signals=[...signals,...state.signals].slice(0,100);
  state.alerts=state.alerts.slice(0,100);
}

// ---- Hunter mode: pick coins with fresh liquidity inflow, not just the biggest ones ----
const heatHist = new Map();   // symbol -> [{t, v, p}]
const firstSeen = new Map();  // symbol -> timestamp first seen (after the warm-up cycle)
let scanCycles = 0;
function rankMap(items, f) { // percentile rank 0..1 of f(item)
  const arr = items.map(f).sort((a, b) => a - b), n = arr.length, out = new Map();
  items.forEach(it => { const v = f(it); let lo = 0; while (lo < n && arr[lo] < v) lo++; out.set(it.symbol, n > 1 ? lo / (n - 1) : 0); });
  return out;
}
function updateHeat(markets, now = Date.now()) {
  scanCycles++;
  for (const m of markets) {
    let h = heatHist.get(m.symbol); if (!h) { h = []; heatHist.set(m.symbol, h); }
    h.push({ t: now, v: m.quoteVolumeUsd, p: m.price });
    while (h.length && now - h[0].t > 75 * 60000) h.shift();
    if (!firstSeen.has(m.symbol)) firstSeen.set(m.symbol, scanCycles <= 1 ? 0 : now); // 0 = known from startup
  }
  const live = new Set(markets.map(m => m.symbol));
  for (const k of [...heatHist.keys()]) if (!live.has(k)) heatHist.delete(k);
}
function heatMetrics(m, now = Date.now()) {
  const h = heatHist.get(m.symbol) || [];
  let ref = null; for (const x of h) { if (now - x.t >= 10 * 60000) ref = x; else break; }
  const volGrowth = ref && ref.v > 0 ? (m.quoteVolumeUsd / ref.v - 1) * 100 : null;
  // surge = recent turnover vs the coin's own average pace. 24h volume is rolling, so add back the volume expected to roll off.
  const winMin = ref ? (now - ref.t) / 60000 : 0, avgPerMin = m.quoteVolumeUsd / 1440;
  const surge = ref && avgPerMin > 0 ? 1 + (m.quoteVolumeUsd - ref.v) / (avgPerMin * winMin) : null;
  const move = ref && ref.p > 0 ? (m.price / ref.p - 1) * 100 : null;
  const fs = firstSeen.get(m.symbol);
  const isNew = !!fs && now - fs < 24 * 3600e3;
  return { volGrowth, surge, move, isNew, windowMin: ref ? Math.round((now - ref.t) / 60000) : 0 };
}
function pickCandidates(markets, now = Date.now()) {
  const total = CONFIG.detailSymbols, nAnch = Math.min(CONFIG.anchorSymbols, total);
  const anchors = markets.slice(0, nAnch).map(m => ({ ...m, scan: { kind: 'anchor' } }));
  const rest = markets.slice(nAnch);
  if (!rest.length || total <= nAnch) return anchors;
  const met = new Map(rest.map(m => [m.symbol, heatMetrics(m, now)]));
  const rv = rankMap(rest, m => met.get(m.symbol).surge ?? 0);
  const rm = rankMap(rest, m => Math.abs(met.get(m.symbol).move ?? 0));
  const rc = rankMap(rest, m => Math.abs(m.change24h || 0));
  const warm = rest.some(m => met.get(m.symbol).surge != null);
  const scored = rest.map(m => {
    const x = met.get(m.symbol);
    const heat = warm ? 0.60 * rv.get(m.symbol) + 0.25 * rm.get(m.symbol) + 0.15 * rc.get(m.symbol) : rc.get(m.symbol);
    return { ...m, scan: { kind: 'hot', heat: Math.round(heat * 100) / 100, volGrowthPct: x.volGrowth == null ? null : Math.round(x.volGrowth * 10) / 10, surge: x.surge == null ? null : Math.round(x.surge * 10) / 10, movePct: x.move == null ? null : Math.round(x.move * 100) / 100, windowMin: x.windowMin } };
  }).sort((a, b) => b.scan.heat - a.scan.heat);
  return anchors.concat(scored.slice(0, total - nAnch));
}

async function refresh() {
  if (state.updating) return;
  state.updating=true;
  try {
    const tickers=await fetchTickers();
    state.markets=aggregateTickers(tickers);
    updateHeat(state.markets);
    await managePaperPositions();

    // Rank symbols by cross-exchange volume and activity; limit deep scans to control rate limits.
    const candidates=pickCandidates(state.markets);
    const analyses=[];
    for (const t of candidates) {
      try {
        const a=await analyzeSymbol(t);
        if (a) { a.scan=t.scan; analyses.push(a); }
      } catch(e) {
        state.errors.unshift({symbol:t.symbol,message:String(e.message||e),time:Date.now()});
      }
      await sleep(CONFIG.requestGapMs);
    }
    state.engineHealth={
      whaleRadar:{active:true,description:'صفقات كبيرة نسبياً من الصفقات العامة'},
      liquidity:{active:true,description:'اختلال وعمق دفتر الأوامر'},
      accumulation:{active:true,description:'ضغط السعر والحجم والتدفق'},
      liquidation:{active:true,description:'OI والتمويل وسياق احتمالية الضغط؛ أحداث التصفية المباشرة غير موحدة'},
      sniperEntry:{active:true,description:'اختراق/إعادة اختبار مع ATR'},
      adaptiveBrain:{active:true,description:'دمج مرجح للأدلة وتصنيف حالة السوق'}
    };
    state.analyses=analyses.sort((a,b)=>b.brain.score-a.brain.score);
    registerSignals(analyses);
    updateOutcomes();
    await managePaperPositions();
    state.lastUpdate=Date.now();
    if (Date.now() - lastSnapshotAt >= CONFIG.snapshotEveryMs) {
      lastSnapshotAt = Date.now();
      logLine({ type:'snapshot', exchanges:Object.fromEntries(Object.entries(state.exchangeStatus).map(([k,v])=>[k,{online:v.online,n:v.instruments,err:v.error}])),
        analyses:(state.analyses||[]).map(a=>({ s:a.symbol, price:a.price, brain:a.brain.score, dir:a.brain.direction, regime:a.brain.regime, eligible:a.brain.eligible, dq:a.brain.dataQuality,
          whale:a.whale.score, liq:a.liquidity.score, acc:a.accumulation.score, lh:a.liquidation.score, entry:a.entry.valid?a.entry.side:(a.entry.reason||'none') })) });
    }
    state.errors=state.errors.slice(0,40);
    saveState();
  } catch(e) {
    state.errors.unshift({message:String(e.message||e),time:Date.now()});
  } finally {
    state.updating=false;
  }
}

// ---------- HTTP + DASHBOARD ----------
function sendJson(res,status,body) {
  res.writeHead(status,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','Access-Control-Allow-Origin':'*'});
  res.end(JSON.stringify(body));
}

// ---------- EDITABLE SETTINGS (dashboard form) ----------
const P = CONFIG.paper;
const SETTINGS = [
  { key:'riskPct', group:'المخاطرة', label:'المخاطرة لكل صفقة (% من الحساب)', min:0.1, max:5, step:0.1, get:()=>P.riskPct, set:v=>{ P.riskPct=v; state.settings.riskPct=v; } },
  { key:'maxOpenPositions', group:'المخاطرة', label:'أقصى عدد صفقات مفتوحة', min:1, max:20, step:1, int:true, get:()=>P.maxOpenPositions, set:v=>{ P.maxOpenPositions=v; } },
  { key:'maxLeverage', group:'المخاطرة', label:'أقصى رافعة (×)', min:1, max:20, step:0.5, get:()=>P.maxLeverage, set:v=>{ P.maxLeverage=v; } },
  { key:'maxDailyLossPct', group:'المخاطرة', label:'حد الخسارة اليومي (% من الرصيد الابتدائي)', min:0.5, max:50, step:0.5, get:()=>P.maxDailyLossPct, set:v=>{ P.maxDailyLossPct=v; } },
  { key:'minStopPct', group:'المخاطرة', label:'أدنى مسافة ستوب (%)', min:0.2, max:5, step:0.1, get:()=>P.minStopPct, set:v=>{ P.minStopPct=v; } },
  { key:'feeRatePct', group:'التكاليف', label:'رسوم المنصة لكل جهة (%)', min:0, max:0.5, step:0.005, get:()=>round(P.feeRate*100,4), set:v=>{ P.feeRate=v/100; } },
  { key:'slippageBps', group:'التكاليف', label:'الانزلاق (نقطة أساس، 1 = 0.01%)', min:0, max:50, step:0.5, get:()=>P.slippageBps, set:v=>{ P.slippageBps=v; } },
  { key:'trailMode', group:'المخاطرة', label:'الوقف المتحرك: 0 = تعادل بعد الهدف 1 فقط، 1 = الوقف على الهدف المحقق، 2 = تدريجي (هدف1: تعادل، هدف2: على الهدف1)', min:0, max:2, step:1, int:true, get:()=>P.trailMode, set:v=>{ P.trailMode=v; } },
  { key:'reentryCooldownMin', group:'المخاطرة', label:'تبريد إعادة الدخول على نفس العملة (دقيقة)', min:0, max:600, step:5, int:true, get:()=>P.reentryCooldownMin, set:v=>{ P.reentryCooldownMin=v; } },
  { key:'minScore', group:'الإشارات', label:'أدنى درجة لإشارة مؤهلة', min:30, max:95, step:1, int:true, get:()=>P.minScore, set:v=>{ P.minScore=v; state.settings.minScore=v; } },
  { key:'nearMissScore', group:'الإشارات', label:'أدنى درجة لتسجيل فرصة قريبة', min:0, max:90, step:1, int:true, get:()=>CONFIG.nearMissScore, set:v=>{ CONFIG.nearMissScore=v; } },
  { key:'refreshSec', group:'المسح', label:'فاصل التحديث (ثانية)', min:15, max:300, step:5, int:true, get:()=>Math.round(CONFIG.refreshMs/1000), set:v=>{ CONFIG.refreshMs=v*1000; state.settings.refreshMs=CONFIG.refreshMs; } },
  { key:'detailSymbols', group:'المسح', label:'عدد العملات للتحليل التفصيلي', min:4, max:30, step:1, int:true, get:()=>CONFIG.detailSymbols, set:v=>{ CONFIG.detailSymbols=v; } },
  { key:'anchorSymbols', group:'المسح', label:'عملات كبرى ثابتة (الباقي لأنشط العملات سيولةً)', min:0, max:12, step:1, int:true, get:()=>CONFIG.anchorSymbols, set:v=>{ CONFIG.anchorSymbols=v; } },
  { key:'minQuoteVolumeM', group:'المسح', label:'أدنى حجم تداول 24 ساعة (مليون دولار)', min:0.5, max:100, step:0.5, get:()=>CONFIG.minQuoteVolumeUsd/1e6, set:v=>{ CONFIG.minQuoteVolumeUsd=v*1e6; } },
  { key:'excludeSymbols', group:'المسح', label:'عملات مستبعدة (مفصولة بفواصل، بدون USDT)', type:'text', get:()=>CONFIG.excludeSymbols, set:v=>{ CONFIG.excludeSymbols=v; setExclude(v); } }
];

function validateSetting(f, raw) {
  if (f.type === 'text') {
    const t = String(raw ?? '').slice(0, 300);
    return /^[A-Za-z0-9,\s_-]*$/.test(t) ? { ok:true, value:t } : { ok:false, error:'أحرف غير مسموحة' };
  }
  const v = Number(raw);
  if (raw === '' || raw === null || !Number.isFinite(v)) return { ok:false, error:'قيمة غير صالحة' };
  if (v < f.min || v > f.max) return { ok:false, error:`يجب أن تكون بين ${f.min} و${f.max}` };
  return { ok:true, value: f.int ? Math.round(v) : v };
}

function applySettings(values, persist = true) {
  const applied = {}, errors = {};
  for (const f of SETTINGS) {
    if (!(f.key in values)) continue;
    const r = validateSetting(f, values[f.key]);
    if (!r.ok) { errors[f.key] = r.error; continue; }
    const before = f.get();
    if (before !== r.value) { f.set(r.value); applied[f.key] = { from: before, to: r.value }; }
  }
  if (persist && Object.keys(applied).length) {
    const all = { _v: SETTINGS_VERSION, ...Object.fromEntries(SETTINGS.map(f => [f.key, f.get()])) };
    try { fs.writeFileSync(CONFIG.settingsFile, JSON.stringify(all, null, 2)); } catch (e) { /* disk may be read-only */ }
    logLine({ type:'settings_change', applied });
  }
  return { applied, errors };
}

// One-time migration (v3): evidence from 119 paper trades showed scores <42 lose money and a 50% daily-loss cap disables protection.
const SETTINGS_VERSION = 3;
const DEFAULT_EXCLUDE = ['ANTHROPIC', 'SKHYNIX', 'KORU', 'MSTU'];
function migrateSettings(saved) {
  if ((saved._v || 0) >= SETTINGS_VERSION) return { values: saved, changed: false };
  const v = { ...saved };
  if (Number(v.minScore) < 42) v.minScore = 42;
  if (!(Number(v.maxDailyLossPct) <= 5)) v.maxDailyLossPct = 5;
  const ex = String(v.excludeSymbols || '').split(',').map(x => x.trim().toUpperCase().replace(/USDT$/, '')).filter(Boolean);
  for (const d of DEFAULT_EXCLUDE) if (!ex.includes(d)) ex.push(d);
  v.excludeSymbols = ex.join(',');
  return { values: v, changed: true };
}
function loadSettings() {
  try {
    const raw = JSON.parse(fs.readFileSync(CONFIG.settingsFile, 'utf8'));
    const m = migrateSettings(raw);
    applySettings(m.values, false);
    console.log('Settings restored from', CONFIG.settingsFile);
    if (m.changed) { // persist migrated values + version marker
      const all = { _v: SETTINGS_VERSION, ...Object.fromEntries(SETTINGS.map(f => [f.key, f.get()])) };
      try { fs.writeFileSync(CONFIG.settingsFile, JSON.stringify(all, null, 2)); } catch (e) { /* read-only disk */ }
      logLine({ type:'settings_migration', version: SETTINGS_VERSION, minScore: all.minScore, maxDailyLossPct: all.maxDailyLossPct });
    }
  } catch (e) { /* none saved yet */ }
}

function authOk(token) {
  const want = process.env.ADMIN_TOKEN;
  if (!want) return true;
  const a = Buffer.from(String(token || '')), b = Buffer.from(want);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function resetPortfolio(startingBalance) {
  const v = Number(startingBalance);
  if (!Number.isFinite(v) || v < 10 || v > 10_000_000) return { ok:false, error:'الرصيد يجب أن يكون بين 10 و10,000,000' };
  Object.assign(state.paper, { startingBalance:v, balance:v, equity:v, realizedPnl:0, unrealizedPnl:0, feesPaid:0 });
  CONFIG.paper.startingBalance = v;
  state.openPositions = []; state.closedPositions = []; lastTradeAt.clear();
  logLine({ type:'portfolio_reset', startingBalance:v });
  saveState();
  return { ok:true };
}

function adjustBalance(amount) {
  const a = Number(amount);
  if (!Number.isFinite(a) || a === 0 || Math.abs(a) > 10_000_000) return { ok:false, error:'مبلغ غير صالح' };
  if (state.paper.balance + a <= 0 || state.paper.startingBalance + a <= 0) return { ok:false, error:'لا يمكن أن يصبح الرصيد صفراً أو سالباً' };
  state.paper.balance += a; state.paper.startingBalance += a; CONFIG.paper.startingBalance = state.paper.startingBalance;
  markToMarket();
  logLine({ type:'balance_adjust', amount:a, balance:state.paper.balance });
  saveState();
  return { ok:true };
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let b = '';
    req.on('data', c => { b += c; if (b.length > 20000) { reject(new Error('too large')); req.destroy(); } });
    req.on('end', () => { try { resolve(JSON.parse(b || '{}')); } catch (e) { reject(e); } });
    req.on('error', reject);
  });
}

async function handlePost(req, res, url) {
  if (req.headers['x-sniper'] !== '1') return sendJson(res, 403, { ok:false, error:'forbidden' });
  let body;
  try { body = await readBody(req); } catch (e) { return sendJson(res, 400, { ok:false, error:'طلب غير صالح' }); }
  if (!authOk(body.token)) return sendJson(res, 401, { ok:false, error:'رمز الإدارة غير صحيح' });
  if (url.pathname === '/api/settings') {
    const r = applySettings(body.values || {});
    return sendJson(res, 200, { ok: !Object.keys(r.errors).length, ...r });
  }
  if (url.pathname === '/api/reset') { const r = resetPortfolio(body.startingBalance); return sendJson(res, r.ok ? 200 : 400, r); }
  if (url.pathname === '/api/adjust-balance') { const r = adjustBalance(body.amount); return sendJson(res, r.ok ? 200 : 400, r); }
  return sendJson(res, 404, { error:'Not found' });
}

function settingsView() {
  return {
    version: '2.1', mode: 'PAPER_ONLY', authRequired: !!process.env.ADMIN_TOKEN,
    schema: SETTINGS.map(f => ({ key:f.key, group:f.group, label:f.label, type:f.type||'number', min:f.min, max:f.max, step:f.step, value:f.get() })),
    startingBalance: state.paper.startingBalance, balance: state.paper.balance,
    node: process.version, startedAt: state.startedAt,
    uptimeMin: Math.round((Date.now() - state.startedAt) / 60000),
    config: {
      refreshMs: CONFIG.refreshMs, detailSymbols: CONFIG.detailSymbols, minQuoteVolumeUsd: CONFIG.minQuoteVolumeUsd,
      maxMarkets: CONFIG.maxMarkets, paper: CONFIG.paper, nearMissScore: CONFIG.nearMissScore,
      outcomeChecksMin: CONFIG.outcomeChecksMin
    },
    envOverrides: { MIN_SCORE: process.env.MIN_SCORE || null, NEAR_MISS_SCORE: process.env.NEAR_MISS_SCORE || null, LOG_FILE: process.env.LOG_FILE || null, STATE_FILE: process.env.STATE_FILE || null },
    backup: { enabled: BACKUP.enabled, lastOkAt: BACKUP.lastOkAt, lastError: BACKUP.lastError },
    persistence: { logFile: CONFIG.logFile, stateFile: CONFIG.stateFile, note: 'On Render free tier the disk is wiped on every restart/deploy; download /api/export and /api/log regularly.' },
    exchangeStatus: state.exchangeStatus, lastUpdate: state.lastUpdate
  };
}
function exportView() {
  return {
    exportedAt: new Date().toISOString(), settings: settingsView(), paper: state.paper,
    openPositions: state.openPositions, closedPositions: state.closedPositions,
    signals: state.signals, alerts: state.alerts.slice(0, 30),
    analyses: (state.analyses || []).map(a => ({ symbol: a.symbol, price: a.price, exchanges: a.exchanges, brain: a.brain, whale: a.whale, liquidity: a.liquidity, accumulation: a.accumulation, liquidation: a.liquidation, entry: a.entry })),
    outcomes: { summary: outcomeSummary(), recent: outcomes.slice(0, 200), pending: pendingOutcomes },
    errors: state.errors.slice(0, 40)
  };
}

const html=`<!doctype html><html lang="ar" dir="rtl" data-theme="dark" data-mode="simple"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#0B0D12">
<title>قنّاص العملات</title>
<script>try{var __t=localStorage.getItem('cs-theme');if(__t==='light'||__t==='dark')document.documentElement.setAttribute('data-theme',__t);var __m=localStorage.getItem('cs-mode');if(__m==='adv'||__m==='simple')document.documentElement.setAttribute('data-mode',__m);}catch(e){}</script>
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Readex+Pro:wght@400;500;600;700&display=swap">
<style>
:root{color-scheme:dark;--bg:#0B0D12;--s1:#14171F;--s2:#1B1F29;--s3:#0F1218;--line:#262B38;--text:#EEF1F6;--t2:#C9D0DE;--muted:#9AA3B5;--acc:#FFB547;--accInk:#1A1204;--sig:#FFB547;--sigT:rgba(255,181,71,.14);--pos:#3DDC97;--posT:rgba(61,220,151,.14);--neg:#FF7A7A;--negT:rgba(255,122,122,.14);--info:#7AA2FF;--infoT:rgba(122,162,255,.14);--flat:#5B6478;--bl:72%}
[data-theme=light]{color-scheme:light;--bg:#F4F0E8;--s1:#FFFDF8;--s2:#EDE6D6;--s3:#F7F3EA;--line:#E2DBCB;--text:#1C1B18;--t2:#3A372F;--muted:#6B655A;--acc:#1C1B18;--accInk:#F4F0E8;--sig:#8A5A00;--sigT:#F6E3B4;--pos:#0E6B5C;--posT:#D3EBE4;--neg:#B3382C;--negT:#F4D9D4;--info:#2D5FB8;--infoT:#DCE6F7;--flat:#A79F8B;--bl:32%}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--text);font-family:'Readex Pro',system-ui,-apple-system,'Segoe UI',Tahoma,Arial,sans-serif;font-size:15px;line-height:1.6;padding-bottom:calc(88px + env(safe-area-inset-bottom))}
a{color:inherit;text-decoration:none}
button{font-family:inherit;color:inherit}
h1,h2,h3,p{margin:0}
.wrap{max-width:1080px;margin:0 auto;padding:0 16px}
.num{font-variant-numeric:tabular-nums}
.muted{color:var(--muted)}.sm{font-size:12px}
.pos{color:var(--pos)}.neg{color:var(--neg)}
.top{padding:14px 0 8px}
.top .in{display:flex;align-items:center;justify-content:space-between;gap:12px;min-height:44px}
.brand{display:flex;align-items:center;gap:10px}
.brand h1{font-size:20px;font-weight:700}
.logo{width:32px;height:32px;border-radius:10px;background:var(--acc);color:var(--accInk);display:grid;place-items:center}
.tools{display:flex;align-items:center;gap:8px}
.pill{display:inline-flex;align-items:center;gap:8px;min-height:32px;padding:0 12px;border-radius:999px;background:var(--s1);border:1px solid var(--line);font-size:12px;color:var(--muted)}
.dot{width:8px;height:8px;border-radius:50%;background:var(--flat);display:inline-block}.dot.on{background:var(--pos)}.dot.mid{background:var(--sig)}.dot.off{background:var(--neg)}
.icon{width:44px;height:44px;border-radius:14px;border:1px solid var(--line);background:var(--s1);display:grid;place-items:center;cursor:pointer;padding:0}
.icon .sun{display:none}[data-theme=light] .icon .sun{display:block}[data-theme=light] .icon .moon{display:none}
.seg{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:4px;padding:4px;background:var(--s1);border:1px solid var(--line);border-radius:14px;margin:8px 0 4px;max-width:420px}
.seg button{min-height:44px;border:0;border-radius:10px;background:transparent;color:var(--muted);font-size:14px;font-weight:500;cursor:pointer}
.seg button[aria-pressed=true]{background:var(--acc);color:var(--accInk);font-weight:600}
.nav{position:fixed;bottom:0;left:0;right:0;z-index:20;display:grid;grid-template-columns:repeat(4,minmax(0,1fr));height:calc(68px + env(safe-area-inset-bottom));padding-bottom:env(safe-area-inset-bottom);background:var(--bg);border-top:1px solid var(--line)}
.nav a{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;font-size:11px;color:var(--muted)}
.nav a.on{color:var(--text);font-weight:600;box-shadow:inset 0 3px 0 var(--acc)}
@media(min-width:760px){body{padding-bottom:40px}.nav{position:sticky;top:0;bottom:auto;height:56px;padding:0;max-width:1080px;margin:8px auto 0;border:1px solid var(--line);border-radius:16px;background:var(--s1);overflow:hidden}.nav a{flex-direction:row;gap:8px;font-size:13px}.nav a.on{box-shadow:inset 0 -3px 0 var(--acc)}}
.view{display:none;padding-top:16px}.view.on{display:block}
[data-mode=simple] .adv{display:none!important}
.card{background:var(--s1);border:1px solid var(--line);border-radius:22px;padding:16px;min-width:0}
.stack{display:flex;flex-direction:column;gap:16px}
.sh{display:flex;align-items:center;justify-content:space-between;gap:8px;min-height:32px;margin-bottom:10px}
.sh h2,.h2{font-size:16px;font-weight:600}.h1{font-size:24px;font-weight:700}
.tag{display:inline-flex;align-items:center;font-size:12px;font-weight:500;padding:3px 10px;border-radius:999px;border:1px solid transparent;white-space:nowrap}
.tag.pos{background:var(--posT);color:var(--pos)}.tag.neg{background:var(--negT);color:var(--neg)}.tag.sig{border-color:var(--sig);color:var(--sig)}.tag.sigf{background:var(--sigT);color:var(--sig)}.tag.info{background:var(--infoT);color:var(--info)}.tag.flat{background:var(--s2);color:var(--t2)}
.hero{display:flex;flex-direction:column;gap:10px}
.rowx{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap}
.big{display:flex;align-items:baseline;gap:8px}.big .num{font-size:46px;font-weight:600;line-height:1.05;letter-spacing:-.01em}
.delta{display:flex;align-items:center;gap:8px;font-size:14px}.delta b{font-weight:600}
.chart{position:relative;height:96px}
.chart svg{display:block;width:100%;height:100%}
.chart .lb{position:absolute;font-size:11px;color:var(--muted);inset-inline-start:0}
.cv-area{fill:var(--pos);fill-opacity:.12}.cv-line{fill:none;stroke:var(--pos);stroke-width:2;stroke-linejoin:round;stroke-linecap:round;vector-effect:non-scaling-stroke}.cv-base{stroke:var(--flat);stroke-width:1;stroke-dasharray:3 4;vector-effect:non-scaling-stroke}
.cv.neg .cv-area{fill:var(--neg)}.cv.neg .cv-line{stroke:var(--neg)}
.mini3{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;padding-top:12px;border-top:1px solid var(--line)}
.mini3 div{display:flex;flex-direction:column;gap:2px}.mini3 span{font-size:11px;color:var(--muted)}.mini3 b{font-size:16px;font-weight:600}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(340px,100%),1fr));gap:12px}
.coin{display:flex;flex-direction:column;gap:12px;background:var(--s1);border:1px solid var(--line);border-radius:20px;padding:16px;min-width:0;cursor:pointer}
.coin:hover{border-color:var(--flat)}
.chd{display:flex;align-items:center;gap:12px}
.badge{width:44px;height:44px;flex:none;border-radius:14px;background:var(--s2);border:1px solid var(--line);display:grid;place-items:center;font-weight:700;font-size:18px}
.who{flex:1;min-width:0;display:flex;flex-direction:column;gap:6px}
.nm{display:flex;align-items:baseline;gap:6px}.nm b{font-size:18px;font-weight:700}
.tags{display:flex;gap:6px;flex-wrap:wrap}
.ring{position:relative;width:44px;height:44px;flex:none}.ring svg{display:block}.ring span{position:absolute;inset:0;display:grid;place-items:center;font-weight:600;font-size:13px}
.rg-bg{fill:none;stroke:var(--line);stroke-width:4}.rg-fg{fill:none;stroke:var(--sig);stroke-width:4;stroke-linecap:round}
.vd{font-size:14px;line-height:1.75;color:var(--t2)}
.meter{display:flex;align-items:center;gap:10px}
.meter .lb{font-size:12px;color:var(--muted);white-space:nowrap}
.segs{flex:1;display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:4px}
.segs i{height:8px;border-radius:4px;background:var(--line)}.segs i.agree{background:var(--pos)}.segs i.oppose{background:var(--neg)}
.cells{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px}
.cell{background:var(--s3);border-radius:12px;padding:10px 12px;display:flex;flex-direction:column;gap:2px;min-width:0}
.cell span{font-size:11px;color:var(--muted)}.cell b{font-size:14px;font-weight:600;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}
.bars6{display:none}
[data-mode=adv] .bars6{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:6px;align-items:end}
.bars6 div{display:flex;flex-direction:column;align-items:center;gap:4px}.bars6 .tr{height:34px;width:100%;display:flex;align-items:flex-end}.bars6 .tr i{display:block;width:100%;border-radius:4px 4px 0 0;background:var(--flat)}.bars6 .tr i.agree{background:var(--pos)}.bars6 .tr i.oppose{background:var(--neg)}.bars6 span{font-size:10px;color:var(--muted);white-space:nowrap}
.note{background:var(--s1);border:1px solid var(--line);border-radius:16px;padding:14px 16px;display:flex;flex-direction:column;gap:6px;font-size:12px;line-height:1.75;color:var(--muted)}.note b{font-size:13px;color:var(--text);font-weight:600}
.empty{border:1px dashed var(--line);border-radius:16px;padding:22px 14px;text-align:center;color:var(--muted);font-size:14px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px}
.kpi{background:var(--s1);border:1px solid var(--line);border-radius:16px;padding:12px 14px;display:flex;flex-direction:column;gap:2px}.kpi span{font-size:12px;color:var(--muted)}.kpi b{font-size:22px;font-weight:600}
.two{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(320px,100%),1fr));gap:12px}
.prog{height:8px;border-radius:4px;background:var(--line);position:relative;direction:rtl;margin:12px 0 6px}.prog i{display:block;height:100%;border-radius:4px;background:var(--sig)}.prog u{position:absolute;top:-4px;width:2px;height:16px;background:var(--text)}
.rd svg{display:block;width:100%;max-width:520px;height:auto;margin:0 auto}
.rd-bg{fill:var(--s3);stroke:var(--line);stroke-width:1.2}.rd-ring{fill:none;stroke:var(--line)}.rd-axis{stroke:var(--line)}.rd-zone{fill:var(--sigT);stroke:var(--sig);stroke-width:1.2;stroke-dasharray:5 5}
.rd-t{fill:var(--text);font-weight:700}.rd-m{fill:var(--muted)}
.sweep{transform-box:view-box;transform-origin:50% 50%;animation:spin 8s linear infinite}.ping{transform-box:fill-box;transform-origin:center;animation:ping 2.4s ease-out infinite}
@keyframes spin{to{transform:rotate(360deg)}}@keyframes ping{0%{transform:scale(1);opacity:.9}100%{transform:scale(3.2);opacity:0}}
@media (prefers-reduced-motion: reduce){.sweep,.ping{animation:none}.ping{opacity:.35}}
.arow{display:flex;align-items:center;gap:12px;min-height:48px;padding:6px 0;border-top:1px solid var(--line)}.arow:first-child{border-top:0}
.arow b{width:56px;font-weight:600}
.abar{flex:1;height:8px;border-radius:4px;background:var(--line);position:relative}.abar i{display:block;height:100%;border-radius:4px;background:var(--flat)}.abar i.ok{background:var(--pos)}.abar u{position:absolute;top:-3px;width:2px;height:14px;background:var(--sig)}
.arow .num{width:28px;text-align:left;font-weight:600}
.back{display:inline-flex;align-items:center;gap:8px;min-height:44px;color:var(--muted);font-size:14px}
.chd2{display:flex;align-items:center;gap:12px;margin-bottom:16px}.chd2 h1{font-size:24px;font-weight:700}
.sumc{display:flex;gap:16px;align-items:center}
.ringL{position:relative;width:76px;height:76px;flex:none}.ringL span{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center;font-weight:700;font-size:22px;line-height:1}.ringL small{font-size:10px;color:var(--muted);font-weight:400}
.gauge{height:12px;border-radius:6px;background:var(--line);position:relative;margin:16px 0 6px}.gauge i{position:absolute;top:0;right:0;height:12px;border-radius:6px;background:var(--sig)}.gauge u{position:absolute;top:-4px;width:2px;height:20px;background:var(--text)}
.gl{display:flex;justify-content:space-between;font-size:12px;color:var(--muted)}.gl b{color:var(--text);font-weight:600}
.eng{display:flex;flex-direction:column;gap:8px;padding:12px 0;border-top:1px solid var(--line)}.eng:first-of-type{border-top:0}
.eng .l1{display:flex;align-items:center;gap:8px}.eng .l1 b{flex:1;font-size:14px;font-weight:600}.eng .l1 .num{font-weight:600;min-width:28px;text-align:left}
.etr{height:8px;border-radius:4px;background:var(--line);overflow:hidden}.etr i{display:block;height:100%;border-radius:4px;background:var(--flat)}.etr i.agree{background:var(--pos)}.etr i.oppose{background:var(--neg)}
.eng .nt{font-size:12px;line-height:1.75;color:var(--muted)}
.eng .wt{font-size:11px;color:var(--muted)}
.rail{position:relative}.rail:before{content:"";position:absolute;top:22px;bottom:22px;inset-inline-start:5px;width:2px;background:var(--line)}
.lv{display:flex;align-items:center;gap:14px;min-height:44px;position:relative;border-radius:12px;padding:0 8px;margin:0 -8px}.lv.me{background:var(--sigT)}
.lv i{width:12px;height:12px;border-radius:50%;flex:none;border:2px solid var(--flat);background:var(--s1);box-sizing:border-box}
.lv.t i{border-color:var(--pos);background:var(--pos)}.lv.s i{border-color:var(--neg);background:var(--neg)}.lv.e i{border-color:var(--sig);background:var(--sig)}.lv.n i{border-color:var(--info);background:var(--info)}.lv.done i{background:var(--pos)}
.lv span{flex:1;font-size:14px}.lv b{font-weight:600;font-variant-numeric:tabular-nums}.lv em{font-style:normal;min-width:56px;text-align:left;font-size:12px;font-weight:600;font-variant-numeric:tabular-nums}
.ev{display:flex;gap:12px;padding:12px 0;border-top:1px solid var(--line)}.ev:first-child{border-top:0}.ev .w{width:72px;flex:none;font-size:12px;color:var(--muted);line-height:1.75}.ev .t{flex:1;font-size:13px;line-height:1.75;color:var(--t2)}
.chipsr{display:flex;gap:8px;margin-bottom:12px}.chipb{min-height:44px;padding:0 16px;border-radius:12px;border:1px solid var(--line);background:var(--s1);color:var(--muted);font-size:13px;cursor:pointer}.chipb.on{background:var(--acc);color:var(--accInk);border-color:var(--acc);font-weight:600}
.stats{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.stat{background:var(--s1);border:1px solid var(--line);border-radius:18px;padding:14px;display:flex;flex-direction:column;gap:4px;min-height:84px}.stat span{font-size:12px;color:var(--muted)}.stat b{font-size:22px;font-weight:600;font-variant-numeric:tabular-nums}.stat small{font-size:11px;color:var(--muted)}
.brow{display:flex;align-items:center;gap:12px;min-height:44px}.brow .l{width:84px;flex:none;display:flex;flex-direction:column}.brow .l b{font-size:13px;font-weight:600}.brow .l small{font-size:11px;color:var(--muted)}
.btr{flex:1;height:10px;border-radius:5px;background:var(--line);overflow:hidden}.btr i{display:block;height:100%;border-radius:5px}
.brow .v{width:56px;text-align:left;font-size:14px;font-weight:600;font-variant-numeric:tabular-nums}
.xrow{display:flex;align-items:center;gap:12px;min-height:44px;border-top:1px solid var(--line)}.xrow i{width:10px;height:10px;border-radius:50%;flex:none}.xrow span{flex:1;font-size:14px}.xrow small{font-size:12px;color:var(--muted)}.xrow b{min-width:60px;text-align:left;font-size:14px;font-weight:600;font-variant-numeric:tabular-nums}
.stk{display:flex;height:14px;border-radius:7px;overflow:hidden;gap:2px;margin:8px 0 4px}.stk i{display:block}
.bw{display:flex;flex-direction:column;gap:4px}.bw h3{font-size:14px;font-weight:700;padding-bottom:6px;border-bottom:2px solid currentColor}.bw div{display:flex;justify-content:space-between;align-items:center;min-height:36px;font-size:14px;border-bottom:1px solid var(--line)}.bw div b{font-weight:600;font-variant-numeric:tabular-nums}
.lrow{display:flex;align-items:center;gap:12px;min-height:56px;padding:8px 0;border-top:1px solid var(--line)}.lrow:first-child{border-top:0}.lrow .m{flex:1;min-width:0;display:flex;flex-direction:column}.lrow .m b{font-weight:600}.lrow .m small{font-size:12px;color:var(--muted)}.lrow .p{font-weight:600;font-variant-numeric:tabular-nums}
.cfgg{margin:10px 0;padding:12px 14px;border:1px solid var(--line);border-radius:14px;background:var(--s3)}
.cfgl{display:flex;justify-content:space-between;align-items:center;gap:12px;margin:10px 0;font-size:13px}
.cfgi{width:140px;min-height:44px;direction:ltr;background:var(--s1);color:var(--text);border:1px solid var(--line);border-radius:10px;padding:8px 10px;font-size:14px;font-family:inherit}
.cfgi:focus{outline:2px solid var(--info);outline-offset:1px}.cfgi.bad{border-color:var(--neg)}
.cbtn{min-height:44px;background:var(--s2);color:var(--text);border:1px solid var(--line);border-radius:12px;padding:0 16px;font-size:14px;cursor:pointer;font-family:inherit}
.cbtn.main{background:var(--acc);color:var(--accInk);border-color:var(--acc);font-weight:600}.cbtn.warn{background:var(--negT);color:var(--neg);border-color:var(--neg)}
.msg.ok{color:var(--pos)}.msg.err{color:var(--neg)}
.links{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}.links a{min-height:44px;display:inline-flex;align-items:center;padding:0 14px;border:1px solid var(--line);border-radius:12px;background:var(--s2);font-size:13px}
.foot{padding:16px 0 8px;color:var(--muted);font-size:12px;line-height:1.9}
.num,.p,.v,.lv b,.lv em,.cell b,.stat b,.kpi b,.bw b,.xrow b,.mini3 b,.delta b,.tag.num{direction:ltr;unicode-bidi:isolate;text-align:right}
.lv em,.xrow b,.brow .v,.lrow .p,.arow .num,.eng .l1 .num,.bw div b{text-align:left}
.hero .big .num{text-align:right}
</style></head><body>
<header class="top"><div class="wrap in">
<div class="brand"><span class="logo"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" aria-hidden="true"><circle cx="12" cy="12" r="7"/><path d="M12 2v5M12 17v5M2 12h5M17 12h5"/></svg></span><h1>قنّاص</h1></div>
<div class="tools">
<span class="pill" id="linkPill" title=""><i class="dot" id="linkDot"></i><span id="linkTxt">جارٍ الاتصال</span></span>
<button class="icon" id="themeBtn" aria-label="تبديل المظهر بين الداكن والفاتح"><svg class="moon" width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 14.5A8 8 0 0 1 9.5 4 8 8 0 1 0 20 14.5z"/></svg><svg class="sun" width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M2 12h2M20 12h2M5 5l1.5 1.5M17.5 17.5L19 19M5 19l1.5-1.5M17.5 6.5L19 5"/></svg></button>
</div>
</div></header>
<div class="wrap"><div class="seg" role="group" aria-label="وضع العرض"><button id="mSimple" aria-pressed="true">مبسط</button><button id="mAdv" aria-pressed="false">متقدم</button></div></div>
<nav class="nav" aria-label="التنقل">
<a href="#home" data-v="home"><svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="4"/><path d="M12 12l5-5"/></svg>الرئيسية</a>
<a href="#perf" data-v="perf"><svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 19V5M4 19h16M8 15l4-4 3 3 5-6"/></svg>الأداء</a>
<a href="#log" data-v="log"><svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><rect x="5" y="4" width="14" height="16" rx="2"/><path d="M9 9h6M9 13h6M9 17h3"/></svg>السجل</a>
<a href="#set" data-v="set"><svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><path d="M5 8h9M18 8h1M5 16h1M10 16h9"/><circle cx="16" cy="8" r="2"/><circle cx="8" cy="16" r="2"/></svg>الإعدادات</a>
</nav>
<main class="wrap">

<section class="view" id="v-home"><div class="stack">
<div class="card hero">
<div class="rowx"><span class="muted sm">الرصيد الورقي</span><span class="tag sigf">تداول تجريبي · بلا أموال حقيقية</span></div>
<div class="big"><span class="num" id="eq">—</span><span class="muted">USDT</span></div>
<div class="delta"><b class="num" id="eqD">—</b><span class="muted">منذ البداية</span></div>
<div class="chart" id="heroChart"></div>
<div class="mini3"><div><span>الصفقات</span><b class="num" id="hN">—</b></div><div><span>نسبة الربح</span><b class="num" id="hW">—</b></div><div><span>أقصى تراجع</span><b class="num neg" id="hD">—</b></div></div>
</div>
<section><div class="sh"><h2>الآن</h2><span class="muted sm" id="nowN"></span></div><div class="cards" id="cards"></div></section>
<section class="adv"><div class="two">
<div class="card"><div class="muted sm">الحالة</div><div id="stDec" style="font-size:20px;font-weight:600;margin:4px 0 6px">جارٍ التحليل</div><div id="stTxt" class="muted" style="font-size:14px"></div><div class="prog"><i id="stFill" style="width:0%"></i><u id="stMark" style="right:70%"></u></div><div class="gl"><span>0</span><span id="stMin">70</span><span>100</span></div></div>
<div class="kpis"><div class="kpi"><span>العملات المراقبة</span><b class="num" id="kM">—</b></div><div class="kpi"><span>إشارات المحاكاة</span><b class="num" id="kS">—</b></div><div class="kpi"><span>المنصات المتصلة</span><b class="num" id="kO">—</b></div><div class="kpi"><span>آخر تحديث</span><b class="num" id="kU" style="font-size:18px">—</b></div></div>
</div></section>
<section class="adv card rd"><div class="sh"><h2>خريطة الفرص</h2><span class="muted sm">كلما اقتربت العملة من المركز ارتفعت درجتها</span></div>
<svg viewBox="0 0 520 520" role="img" aria-label="رادار يعرض العملات حسب الدرجة">
<defs><linearGradient id="swg" x1="1" y1="0" x2="0" y2="0"><stop offset="0" style="stop-color:var(--pos);stop-opacity:0"/><stop offset="1" style="stop-color:var(--pos);stop-opacity:.32"/></linearGradient></defs>
<circle class="rd-bg" cx="260" cy="260" r="240"/><circle class="rd-ring" cx="260" cy="260" r="168"/><circle class="rd-ring" cx="260" cy="260" r="120"/>
<circle class="rd-zone" id="zone" cx="260" cy="260" r="72"/>
<path class="rd-axis" d="M260 20V500M20 260H500"/>
<text class="rd-m" id="zoneTxt" x="260" y="204" text-anchor="middle" font-size="11">حد الإشارة 70</text>
<g class="sweep"><path d="M260 260 L260 20 A240 240 0 0 0 76.2 105.7 Z" fill="url(#swg)"/><line x1="260" y1="260" x2="260" y2="20" style="stroke:var(--pos)" stroke-width="1.6" stroke-opacity=".8"/></g>
<circle cx="260" cy="260" r="3" style="fill:var(--pos)"/>
<g id="blips"></g></svg></section>
<section class="adv card"><div class="sh"><h2>كل العملات المحللة</h2><span class="muted sm">الشارة الصفراء هي حد الدخول</span></div><div id="alist"></div></section>
<aside class="note"><b>كيف أقرأ الدرجة؟</b><span>الدرجة من 100، ويفتح النظام صفقة ورقية عند بلوغ الحد الأدنى مع تأكيد سعري. الأعمدة الستة تُظهر موقف كل محرك: الأخضر يؤيد الاتجاه، والأحمر يعارضه، والرمادي محايد. وليست الدرجة وعداً بالربح.</span></aside>
</div></section>

<section class="view" id="v-coin"><a class="back" href="#home"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M9 5l7 7-7 7"/></svg>رجوع</a><div id="coinBox"></div></section>

<section class="view" id="v-perf"><div class="stack">
<div class="sh"><h1 class="h1">الأداء</h1><span class="muted sm" id="pSpan"></span></div>
<div class="chipsr"><button class="chipb on" data-r="all">الكل</button><button class="chipb" data-r="24h">آخر 24 ساعة</button></div>
<div class="card hero"><div class="rowx"><div><div class="muted sm">قيمة المحفظة</div><div class="big"><span class="num" id="pEq" style="font-size:36px">—</span></div></div><b class="num" id="pEqD" style="font-size:16px">—</b></div>
<div class="chart" id="pChart" style="height:176px"></div></div>
<section class="stats" id="pStats"></section>
<section class="card"><div class="sh"><h2>النتيجة حسب درجة الإشارة</h2></div><div id="pBuckets"></div><p class="muted sm" id="pBNote" style="margin-top:8px;line-height:1.75"></p></section>
<section class="card"><div class="sh"><h2>كيف أُغلقت الصفقات</h2></div><div id="pExits"></div></section>
<section class="two"><div class="bw pos" id="pBest"></div><div class="bw neg" id="pWorst"></div></section>
<section class="adv card"><div class="sh"><h2>جودة الإشارات بعد ساعة</h2></div><div id="pOut"></div></section>
</div></section>

<section class="view" id="v-log"><div class="stack">
<div class="sh"><h1 class="h1">السجل</h1></div>
<section class="card"><div class="sh"><h2>الصفقات المفتوحة</h2></div><div id="lOpen"></div></section>
<section class="card"><div class="sh"><h2>آخر الصفقات المغلقة</h2></div><div id="lClosed"></div></section>
<section class="card"><div class="sh"><h2>تنبيهات القنّاص</h2></div><div id="lAlerts"></div></section>
</div></section>

<section class="view" id="v-set"><div class="stack">
<div class="sh"><h1 class="h1">الإعدادات</h1></div>
<section class="card"><div class="sh"><h2>إعدادات المحاكاة</h2></div>
<div class="cfgg"><b>الرصيد</b>
<div class="muted sm" id="cfgBalInfo"></div>
<label class="cfgl"><span>تعديل الرصيد: مبلغ (+ إيداع / - سحب)</span><input class="cfgi" id="cfgAmt" type="number" step="any" placeholder="500 أو -200"></label>
<button class="cbtn" id="cfgAdjBtn">تنفيذ</button>
<label class="cfgl"><span>إعادة ضبط المحفظة برصيد ابتدائي جديد</span><input class="cfgi" id="cfgBal" type="number" min="10" step="any" placeholder="1000"></label>
<button class="cbtn warn" id="cfgResetBtn">إعادة ضبط (تمسح الصفقات)</button></div>
<div id="cfgForm"></div>
<div class="cfgg" id="cfgAuth" style="display:none"><label class="cfgl"><span>رمز الإدارة</span><input class="cfgi" id="cfgToken" type="password" autocomplete="off"></label></div>
<button class="cbtn main" id="cfgSaveBtn">حفظ الإعدادات</button>
<div class="muted sm msg" id="cfgMsg" style="margin-top:8px"></div>
<div class="muted sm" style="margin-top:6px;line-height:1.75">التغييرات تسري على الصفقات الجديدة فقط. العملات المستبعدة تُكتب بدون USDT وتفصل بينها فواصل.</div></section>
<section class="card"><div class="sh"><h2>البيانات والنسخ الاحتياطي</h2></div><div class="muted sm" id="bkStatus" style="margin-bottom:8px"></div><div class="muted sm" style="line-height:1.75">للمراجعة: حمّل التصدير وأرسله لي. النسخ الاحتياطي يحفظ البيانات خارج الخادم عند كل نشر.</div>
<div class="links"><a href="/api/export">تصدير الحالة الكاملة</a><a href="/api/log">سجل الأحداث</a><a href="/api/settings" target="_blank" rel="noopener">الإعدادات (JSON)</a><a href="/api/outcomes" target="_blank" rel="noopener">نتائج الفرص</a></div>
<div class="muted sm" id="exchList" style="margin-top:12px"></div></section>
<div class="foot">تنبيه تقني: هذه منظومة تجريبية تعتمد واجهات REST العامة وقد تتأخر أو تُرفض بعض الطلبات بسبب حدود المنصات. رادار الحيتان يرصد صفقات كبيرة نسبياً ولا يكشف هوية المتداول. محرك التصفية يستخدم التمويل والفائدة المفتوحة كسياق ولا يدّعي امتلاك تدفق تصفيات موحد. نتائج التداول الورقي تقريبية ولا تثبت ربحية مستقبلية.</div>
</div></section>

</main>
<script>
var $=function(id){return document.getElementById(id);};
var S=null,OUT=null,CUR={v:'home',sym:null},RANGE='all';
var ROOT=document.documentElement;
function lsGet(k){try{return localStorage.getItem(k);}catch(e){return null;}}
function lsSet(k,v){try{localStorage.setItem(k,v);}catch(e){}}
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function fmt(x,d){return Number(x||0).toLocaleString('en-US',{maximumFractionDigits:d==null?2:d});}
function sgn(x,d){var n=Number(x||0);return (n>0?'+':'')+fmt(n,d);}
function px(n){n=Number(n||0);var a=Math.abs(n);return fmt(n,a>=1000?2:a>=1?4:a>=0.01?5:8);}
function tm(x){return x?new Date(x).toLocaleTimeString('en-GB'):'—';}
function base(sym){return String(sym).replace(/USDT$/,'');}
function hash(str){var h=0;for(var i=0;i<str.length;i++){h=(h*31+str.charCodeAt(i))|0;}return Math.abs(h);}
function ago(t){var d=Date.now()-t;if(d<60000)return 'الآن';var m=Math.floor(d/60000);if(m<60)return 'قبل '+m+' دقيقة';var h=Math.floor(m/60);if(h<24)return 'قبل '+h+' ساعة';return new Date(t).toLocaleDateString('en-GB');}
function usd(n){n=Number(n||0);return n>=1e6?(n/1e6).toFixed(2)+' مليون دولار':n>=1e3?(n/1e3).toFixed(1)+' ألف دولار':Math.round(n)+' دولار';}
function cls(n){return n>0?'pos':n<0?'neg':'';}
var ENG=[['whale','رادار الحيتان','الحيتان'],['liquidity','السيولة','السيولة'],['accumulation','التجميع والتوزيع','التجميع'],['liquidation','صائد التصفيات','التصفية'],['priceConfirmation','تأكيد السعر','السعر'],['marketContext','سياق السوق','السياق']];
var FLAT={whale:'محايد',liquidity:'متوازن',accumulation:'محايد',liquidation:'لا ضغط',priceConfirmation:'غير مؤكد',marketContext:'—'};
var REGIME={trending:'اتجاهي',high_volatility:'تقلب عالٍ',range_or_low_momentum:'عرضي أو زخم ضعيف'};
var REASON={TAKE_PROFIT_3:'الهدف الثالث',STOP_BREAKEVEN:'التعادل بعد هدف',STOP_TRAIL:'وقف متحرك عند هدف',STOP_LOSS:'وقف الخسارة'};
var sideAr=function(s){return s==='LONG'?'شراء':s==='SHORT'?'بيع':'محايد';};

/* ---------- engines ---------- */
function mktOf(sym){var m=S&&S.markets;if(!m)return null;for(var i=0;i<m.length;i++){if(m[i].symbol===sym)return m[i];}return null;}
function engBias(a,key,mkt){
 if(key==='whale'||key==='liquidity'||key==='accumulation'){var b=a[key]&&a[key].bias;return b==='buy'?'LONG':b==='sell'?'SHORT':null;}
 if(key==='liquidation'){var c=a.liquidation&&a.liquidation.squeezeContext;return c==='crowded_shorts_risk'?'LONG':c==='crowded_longs_risk'?'SHORT':null;}
 if(key==='priceConfirmation')return a.entry&&a.entry.valid?a.entry.side:null;
 if(key==='marketContext')return mkt?(mkt.change24h>=0?'LONG':'SHORT'):null;
 return null;
}
function engNote(a,key,mkt){
 var w=a.whale,l=a.liquidity,c=a.accumulation,q=a.liquidation,e=a.entry||{};
 if(key==='whale'){return w.largeTrades?(w.largeTrades+' صفقة كبيرة: شراء '+usd(w.buyUsd)+' وبيع '+usd(w.sellUsd)+'. حد الرصد '+usd(w.thresholdUsd)+'.'):('لا صفقات كبيرة فوق '+usd(w.thresholdUsd)+' في الفترة المرصودة.');}
 if(key==='liquidity'){return 'عمق الطلب '+usd(l.bidDepthUsd)+' مقابل عرض '+usd(l.askDepthUsd)+'، واختلال '+fmt(Math.abs(l.imbalance),1)+'%.';}
 if(key==='accumulation'){if(c.phase==='unknown')return c.note||'شموع غير كافية.';return 'السعر '+sgn(c.priceChangePct,1)+'% مع انضغاط '+fmt(c.compression,0)+'% وحجم '+fmt(c.volumeRatio,2)+' ضعف'+(c.phase==='possible_accumulation'?'، نمط تجميع محتمل.':c.phase==='possible_distribution'?'، نمط توزيع محتمل.':'، دون نمط واضح.');}
 if(key==='liquidation'){var s='التمويل '+fmt(q.fundingRate*100,3)+'% وتغيّر الفائدة المفتوحة '+sgn(q.openInterestChangePct,1)+'%';if(q.squeezeContext==='crowded_longs_risk')s+='، مراكز الشراء مزدحمة (خطر تصفية)';else if(q.squeezeContext==='crowded_shorts_risk')s+='، مراكز البيع مزدحمة (خطر ضغط شراء)';s+='.';if(!q.liquidationFeedAvailable)s+=' تدفق التصفيات الموحد غير متاح من المنصات.';return s;}
 if(key==='priceConfirmation'){if(e.valid)return (e.setup==='breakout'?'اختراق':'إعادة اختبار')+' مؤكد بزخم '+sgn(e.momentumPct,2)+'% وحجم تداول '+fmt(e.volumeRatio,2)+' ضعف المعتاد.';return (e.reason||'لا توجد إشارة دخول مؤكدة')+(e.momentumPct!=null?' · زخم '+sgn(e.momentumPct,2)+'%':'')+'.';}
 if(key==='marketContext'){return 'نظام السوق: '+(REGIME[a.brain.regime]||a.brain.regime)+(mkt?'، وتغيّر 24 ساعة '+sgn(mkt.change24h,1)+'%':'')+'.';}
 return '';
}
function engines(a,dirSide){
 var mkt=mktOf(a.symbol),ev={};(a.brain.evidence||[]).forEach(function(x){ev[x.engine]=x;});
 return ENG.map(function(d){
  var x=ev[d[0]]||{score:0,weight:0},b=engBias(a,d[0],mkt),sc=Number(x.score)||0,st='flat';
  if(b&&sc>=35&&(dirSide==='LONG'||dirSide==='SHORT'))st=(b===dirSide)?'agree':'oppose';
  return {key:d[0],name:d[1],short:d[2],score:sc,weight:Math.round((x.weight||0)*100),bias:b,st:st,label:b?sideAr(b):FLAT[d[0]],note:engNote(a,d[0],mkt)};
 });
}
function tally(es){var n={agree:0,oppose:0};es.forEach(function(e){if(e.st==='agree')n.agree++;if(e.st==='oppose')n.oppose++;});return n;}
function joinAr(list){if(list.length<=1)return list.join('');if(list.length===2)return list[0]+' و'+list[1];return list.slice(0,-1).join('، ')+' و'+list[list.length-1];}

/* ---------- coins (open + signals + watch) ---------- */
function buildCoins(){
 var min=(S.settings&&S.settings.minScore)||70,an=S.analyses||[],map={},out=[],seen={};
 an.forEach(function(a){map[a.symbol]=a;});
 (S.openPositions||[]).forEach(function(q){if(seen[q.symbol])return;seen[q.symbol]=1;out.push({kind:'open',sym:q.symbol,pos:q,a:map[q.symbol]||null,side:q.side,score:q.score});});
 an.forEach(function(a){if(seen[a.symbol]||!a.brain.eligible)return;seen[a.symbol]=1;out.push({kind:'signal',sym:a.symbol,pos:null,a:a,side:a.entry.side,score:a.brain.score});});
 an.forEach(function(a){if(seen[a.symbol])return;seen[a.symbol]=1;var d=a.brain.direction;out.push({kind:'watch',sym:a.symbol,pos:null,a:a,side:(d==='LONG'||d==='SHORT')?d:null,score:a.brain.score});});
 out.forEach(function(c){c.min=min;c.es=c.a?engines(c.a,c.side):null;c.verdict=verdictOf(c);});
 return out;
}
function verdictOf(c){
 var a=c.a,q=c.pos,min=c.min,es=c.es,t=es?tally(es):{agree:0,oppose:0};
 if(c.kind==='open'){
  var up=q.unrealizedPnl||0,n=q.targetHit||0,ord=['الأول','الثاني','الثالث'];
  var s='الصفقة '+(up>=0?'في ربح ':'في خسارة ')+fmt(Math.abs(up))+' USDT';
  s+=n>0?('، وتحقق الهدف '+ord[n-1]+(n<3?'، ونُقل الوقف لحماية الربح.':'.')):'، ولم يتحقق أي هدف بعد.';
  return s;
 }
 if(!a)return '';
 var hs=a.scan&&a.scan.surge>=2?(' تدفق السيولة '+fmt(a.scan.surge,1)+' ضعف المعتاد خلال '+a.scan.windowMin+' دقيقة.'):'';
 if(c.kind==='signal'){
  var e=a.entry,s2=(e.setup==='breakout'?'إشارة اختراق':'إشارة إعادة اختبار')+' بزخم '+sgn(e.momentumPct,2)+'% وحجم تداول '+fmt(e.volumeRatio,1)+' ضعف المعتاد.';
  var opp=es.filter(function(x){return x.st==='oppose';}).map(function(x){return x.short;});
  if(opp.length)s2+=' تنبيه: '+joinAr(opp)+' تميل عكس الاتجاه.';
  s2+=hs;
  if(a.brain.score-min<=3)s2+=' الدرجة فوق الحد بفارق ضئيل.';
  else if(t.agree>=4)s2+=' توافق قوي بين المحركات.';
  return s2;
 }
 var up2=[],dn=[];
 es.forEach(function(x){if(x.bias&&x.score>=35&&x.key!=='marketContext'){(x.bias==='LONG'?up2:dn).push(x.short);}});
 var lean=up2.length>dn.length?['للشراء',up2]:dn.length>up2.length?['للبيع',dn]:null;
 var why=(a.entry&&a.entry.reason)?a.entry.reason:(a.brain.reason||'');
 if(lean)return joinAr(lean[1].slice(0,3))+' تميل '+lean[0]+'، لكن '+why.replace(/^لا /,'لا ')+'، فينتظر النظام.';
 return 'المحركات غير متفقة على اتجاه واضح، فينتظر النظام. '+why+'.';
}

/* ---------- pieces ---------- */
function ringHtml(score){var d=(Math.max(0,Math.min(100,score))/100*113.1).toFixed(1);return '<div class="ring"><svg width="44" height="44" viewBox="0 0 44 44" aria-hidden="true"><circle class="rg-bg" cx="22" cy="22" r="18"/><circle class="rg-fg" cx="22" cy="22" r="18" stroke-dasharray="'+d+' 113.1" transform="rotate(-90 22 22)"/></svg><span class="num">'+score+'</span></div>';}
function cellsOf(c){
 var a=c.a,q=c.pos,e=a&&a.entry||{};
 if(c.kind==='open')return [['الربح غير المحقق',sgn(q.unrealizedPnl),cls(q.unrealizedPnl)],['الأهداف',(q.targetHit||0)+' من 3',''],['الوقف',px(q.stop),'']];
 if(c.kind==='signal')return [['الدخول',px(e.entry),''],['الوقف',px(e.stop),'neg'],['الهدف 1',px(e.targets[0]),'pos']];
 return [['المقاومة',e.resistance?px(e.resistance):'—',''],['الدعم',e.support?px(e.support):'—',''],['السعر',a?px(a.price):'—','']];
}
function stateTags(c){
 var st=c.kind==='open'?'<span class="tag pos">صفقة مفتوحة</span>':c.kind==='signal'?'<span class="tag sig">إشارة جديدة</span>':'<span class="tag info">مراقبة</span>';
 var sd=c.side?'<span class="tag '+(c.side==='LONG'?'pos':'neg')+'">'+(c.kind==='watch'?'ميل ':'')+sideAr(c.side)+'</span>':'<span class="tag flat">محايد</span>';
 var hot='',w=c.a&&c.a.whale;
 if(c.a&&c.a.scan&&c.a.scan.kind==='hot'&&c.a.scan.surge>=2)hot+='<span class="tag sigf">سيولة داخلة ×'+fmt(c.a.scan.surge,1)+'</span>';
 if(w&&w.largeTrades>=2&&w.bias==='buy')hot+='<span class="tag pos">حيتان تشتري</span>';
 else if(w&&w.largeTrades>=2&&w.bias==='sell')hot+='<span class="tag neg">حيتان تبيع</span>';
 return st+sd+hot;
}
function meterHtml(c){
 if(!c.es)return '';
 var t=tally(c.es),segs=c.es.map(function(e){return '<i class="'+e.st+'"></i>';}).join('');
 return '<div class="meter"><span class="lb">تأييد '+t.agree+' من 6'+(t.oppose?' · <span class="neg">معارضة '+t.oppose+'</span>':'')+'</span><div class="segs">'+segs+'</div></div>';
}
function bars6(c){
 if(!c.es)return '';
 return '<div class="bars6">'+c.es.map(function(e){return '<div><div class="tr"><i class="'+e.st+'" style="height:'+Math.max(4,Math.round(e.score*0.34))+'px"></i></div><span>'+esc(e.short)+'</span></div>';}).join('')+'</div>';
}
function cardHtml(c){
 var hue=hash(c.sym)%360;
 var cells=cellsOf(c).map(function(x){return '<div class="cell"><span>'+x[0]+'</span><b class="'+x[2]+'">'+esc(x[1])+'</b></div>';}).join('');
 return '<a class="coin" href="#coin/'+encodeURIComponent(c.sym)+'"><div class="chd"><span class="badge" style="color:hsl('+hue+',60%,var(--bl))">'+esc(base(c.sym).charAt(0))+'</span><div class="who"><div class="nm"><b>'+esc(base(c.sym))+'</b><span class="muted sm">USDT</span></div><div class="tags">'+stateTags(c)+'</div></div>'+ringHtml(c.score)+'</div>'
  +(c.verdict?'<p class="vd">'+esc(c.verdict)+'</p>':'')+meterHtml(c)+bars6(c)+'<div class="cells">'+cells+'</div></a>';
}
function curve(vals,W,H,base0){
 var n=vals.length,lo=Math.min.apply(null,vals.concat([base0])),hi=Math.max.apply(null,vals.concat([base0]));if(hi-lo<1e-9){hi+=1;lo-=1;}
 var pad=6,X=function(i){return pad+(W-2*pad)*i/(n-1);},Y=function(v){return H-pad-(H-2*pad)*(v-lo)/(hi-lo);};
 var d='M'+vals.map(function(v,i){return X(i).toFixed(1)+' '+Y(v).toFixed(1);}).join(' L');
 var yb=Y(base0);
 return {svg:'<svg viewBox="0 0 '+W+' '+H+'" preserveAspectRatio="none" class="cv'+(vals[n-1]<base0?' neg':'')+'" role="img" aria-label="منحنى الرصيد"><path class="cv-area" d="'+d+' L'+X(n-1).toFixed(1)+' '+H+' L'+X(0).toFixed(1)+' '+H+' Z"/><line class="cv-base" x1="0" x2="'+W+'" y1="'+yb.toFixed(1)+'" y2="'+yb.toFixed(1)+'"/><path class="cv-line" d="'+d+'"/></svg>',yb:yb/H*100,lo:lo,hi:hi};
}
function series(range){
 var p=S.paper,closed=(S.closedPositions||[]).slice().sort(function(a,b){return a.closedAt-b.closedAt;});
 var eq=p.startingBalance,pts=[{t:closed.length?closed[0].openedAt:Date.now(),v:eq}];
 closed.forEach(function(q){eq+=q.netPnl;pts.push({t:q.closedAt,v:eq});});
 pts.push({t:Date.now(),v:eq+(p.unrealizedPnl||0)});
 if(range==='24h'){var cut=Date.now()-864e5,prev=pts[0].v,keep=[];pts.forEach(function(x){if(x.t<cut)prev=x.v;else keep.push(x);});keep.unshift({t:cut,v:prev});pts=keep;}
 return {pts:pts,closed:closed.filter(function(q){return range==='all'||q.closedAt>=Date.now()-864e5;})};
}
function maxDD(vals){var pk=vals[0],dd=0;vals.forEach(function(v){if(v>pk)pk=v;if(pk-v>dd)dd=pk-v;});return dd;}
function statsOf(cl){
 var n=cl.length,w=cl.filter(function(q){return q.netPnl>0;}),l=cl.filter(function(q){return q.netPnl<=0;});
 var sum=function(a,f){return a.reduce(function(s,x){return s+f(x);},0);};
 return {n:n,wins:w.length,net:sum(cl,function(q){return q.netPnl;}),gross:sum(cl,function(q){return q.grossPnl;}),fees:sum(cl,function(q){return (q.entryFee||0)+(q.exitFee||0);}),avgW:w.length?sum(w,function(q){return q.netPnl;})/w.length:0,avgL:l.length?sum(l,function(q){return q.netPnl;})/l.length:0};
}

/* ---------- views ---------- */
function renderHome(){
 var p=S.paper,min=(S.settings&&S.settings.minScore)||70,sr=series('all'),vals=sr.pts.map(function(x){return x.v;}),st=statsOf(sr.closed);
 $('eq').textContent=fmt(p.equity);
 var d=p.equity-p.startingBalance;$('eqD').textContent=sgn(d)+' ('+sgn(d/p.startingBalance*100,1)+'%)';$('eqD').className='num '+cls(d);
 if(sr.closed.length){var cv=curve(vals,342,96,p.startingBalance);$('heroChart').innerHTML=cv.svg+'<span class="lb" style="top:calc('+cv.yb.toFixed(1)+'% + 2px)">'+fmt(p.startingBalance,0)+' بداية</span>';}
 else $('heroChart').innerHTML='<div class="empty" style="height:96px;display:grid;place-items:center;padding:0">لا توجد صفقات مغلقة بعد</div>';
 $('hN').textContent=st.n;$('hW').textContent=st.n?Math.round(st.wins/st.n*100)+'%':'—';$('hD').textContent=st.n?fmt(maxDD(vals)/p.startingBalance*100,1)+'%':'—';
 var coins=buildCoins(),lim=ROOT.getAttribute('data-mode')==='adv'?8:4;
 $('nowN').textContent=coins.length+' عملة تحت المراقبة';
 $('cards').innerHTML=coins.slice(0,lim).map(cardHtml).join('')||'<div class="empty" style="grid-column:1/-1">بانتظار أول دورة تحليل...</div>';
 /* advanced */
 var an=S.analyses||[],top=an[0],elig=an.filter(function(a){return a.brain.eligible;});
 var dec=$('stDec');
 if(elig.length){dec.textContent='إشارة: '+base(elig[0].symbol)+' '+sideAr(elig[0].entry.side);dec.className='pos';dec.style.color='';}
 else{dec.textContent=top?'انتظار':'جارٍ التحليل';dec.className='';dec.style.color='var(--sig)';}
 $('stTxt').innerHTML=top?('أقرب هدف <b>'+esc(base(top.symbol))+'</b> بدرجة <b class="num">'+top.brain.score+'</b> من <b class="num">'+min+'</b>.'):'بانتظار أول دورة تحليل.';
 $('stFill').style.width=(top?top.brain.score:0)+'%';$('stMark').style.right=min+'%';$('stMin').textContent='الحد '+min;
 $('kM').textContent=S.markets.length;$('kS').textContent=S.signals.length;
 var ex=S.exchangeStatus||{},on=Object.keys(ex).filter(function(k){return ex[k].online;}).length;$('kO').textContent=on+'/4';$('kU').textContent=tm(S.lastUpdate);
 drawRadar(an,min,top&&top.symbol);
 $('alist').innerHTML=an.map(function(a){var sd=a.brain.direction;return '<a class="arow" href="#coin/'+encodeURIComponent(a.symbol)+'"><b>'+esc(base(a.symbol))+'</b><span class="abar"><i class="'+(a.brain.eligible?'ok':'')+'" style="width:'+a.brain.score+'%"></i><u style="right:'+min+'%"></u></span><span class="num">'+a.brain.score+'</span><span class="tag '+(a.brain.eligible?(sd==='LONG'?'pos':'neg'):'flat')+'">'+(a.brain.eligible?sideAr(a.entry.side):'انتظار')+'</span></a>';}).join('')||'<div class="empty">بانتظار التحليل التفصيلي...</div>';
}
function rad(score){return 240-2.4*Math.max(0,Math.min(100,score));}
function drawRadar(list,min,topSym){
 $('zone').setAttribute('r',rad(min).toFixed(1));$('zoneTxt').setAttribute('y',(260-rad(min)+16).toFixed(1));$('zoneTxt').textContent='حد الإشارة '+min;
 var placed=[],h='';
 list.slice(0,14).sort(function(a,b){return a.symbol<b.symbol?-1:1;}).forEach(function(a){
  var r=rad(a.brain.score),ang=hash(a.symbol)%360,x=0,y=0;
  for(var t=0;t<14;t++){var rr=ang*Math.PI/180;x=260+r*Math.sin(rr);y=260-r*Math.cos(rr);
   var clash=placed.some(function(p){return Math.hypot(p.x-x,p.y-y)<46;});
   if(!clash||t===13){placed.push({x:x,y:y});break;}ang=(ang+23)%360;}
  var top=a.symbol===topSym,col=a.brain.eligible?'var(--pos)':top?'var(--sig)':'var(--flat)';
  var side=x<260?'end':'start';if(x>410)side='end';if(x<110)side='start';var tx=side==='start'?x+12:x-12;
  if(top)h+='<circle class="ping" cx="'+x.toFixed(1)+'" cy="'+y.toFixed(1)+'" r="6" fill="none" style="stroke:'+col+'" stroke-width="1.5"/>';
  h+='<circle cx="'+x.toFixed(1)+'" cy="'+y.toFixed(1)+'" r="'+(top?6:4.5)+'" style="fill:'+col+'"/>';
  h+='<text class="rd-t" x="'+tx.toFixed(1)+'" y="'+(y-3).toFixed(1)+'" text-anchor="'+side+'" font-size="'+(top?14:12)+'">'+esc(base(a.symbol))+'</text>';
  h+='<text class="rd-m" x="'+tx.toFixed(1)+'" y="'+(y+11).toFixed(1)+'" text-anchor="'+side+'" font-size="11">'+a.brain.score+'</text>';
 });
 $('blips').innerHTML=h;
}
function levelsOf(c){
 var a=c.a,q=c.pos,e=a&&a.entry,items=[],ent;
 if(q){ent=q.entry;(q.targets||[]).forEach(function(t,i){items.push({l:'الهدف '+(i+1),p:t,k:'t',done:(q.targetHit||0)>i});});items.push({l:q.targetHit>0?'الوقف المتحرك':'وقف الخسارة',p:q.stop,k:'s'});items.push({l:'الدخول',p:q.entry,k:'e'});if(q.markPrice)items.push({l:'السعر الحالي',p:q.markPrice,k:'n'});}
 else if(e&&e.valid){ent=e.entry;e.targets.forEach(function(t,i){items.push({l:'الهدف '+(i+1),p:t,k:'t'});});items.push({l:'وقف الخسارة',p:e.stop,k:'s'});items.push({l:'الدخول',p:e.entry,k:'e'});if(a.price)items.push({l:'السعر الحالي',p:a.price,k:'n'});}
 else if(a){ent=a.price;items.push({l:'السعر الحالي',p:a.price,k:'n'});}
 if(e&&e.resistance)items.push({l:'أقرب مقاومة',p:e.resistance,k:'m'});
 if(e&&e.support)items.push({l:'أقرب دعم',p:e.support,k:'m'});
 items.sort(function(x,y){return y.p-x.p;});
 return {items:items,ent:ent};
}
function renderCoin(){
 var sym=CUR.sym,box=$('coinBox'),coins=buildCoins(),c=null;
 coins.forEach(function(x){if(x.sym===sym)c=x;});
 if(!c){box.innerHTML='<div class="empty" style="margin-top:12px">لا توجد بيانات حالية لهذه العملة. قد تكون خرجت من قائمة التحليل.</div>';return;}
 var a=c.a,min=c.min,adv=ROOT.getAttribute('data-mode')==='adv';
 var h='<div class="chd2"><span class="badge" style="color:hsl('+(hash(c.sym)%360)+',60%,var(--bl))">'+esc(base(c.sym).charAt(0))+'</span><div class="who"><h1>'+esc(base(c.sym))+' <span class="muted sm">USDT</span></h1><div class="tags">'+stateTags(c)+'</div></div></div><div class="stack">';
 h+='<section class="card"><div class="sumc"><div class="ringL"><svg width="76" height="76" viewBox="0 0 44 44" aria-hidden="true"><circle class="rg-bg" cx="22" cy="22" r="18" style="stroke-width:3.5"/><circle class="rg-fg" cx="22" cy="22" r="18" style="stroke-width:3.5" stroke-dasharray="'+(Math.min(100,c.score)/100*113.1).toFixed(1)+' 113.1" transform="rotate(-90 22 22)"/></svg><span class="num">'+c.score+'<small>من 100</small></span></div><p class="vd">'+esc(c.verdict)+'</p></div>';
 h+='<div class="gauge"><i style="width:'+Math.min(100,c.score)+'%"></i><u style="right:'+min+'%"></u></div><div class="gl"><span>0</span><b>حد الدخول '+min+(c.score>=min?(' · فوقه بـ '+(c.score-min)+' نقطة'):(' · دونه بـ '+(min-c.score)+' نقطة'))+'</b><span>100</span></div></section>';
 if(c.es){
  h+='<section class="card"><div class="sh"><h2>المحركات الستة</h2><span class="muted sm">قوة الدليل من 100</span></div>';
  c.es.forEach(function(e){
   h+='<div class="eng"><div class="l1"><b>'+esc(e.name)+'</b><span class="tag '+(e.st==='agree'?'pos':e.st==='oppose'?'neg':'flat')+'">'+esc(e.label)+'</span><span class="num">'+e.score+'</span></div><div class="etr"><i class="'+e.st+'" style="width:'+e.score+'%"></i></div>'+(adv?'<div style="display:flex;gap:8px;align-items:flex-start"><span class="nt" style="flex:1">'+esc(e.note)+'</span><span class="wt">الوزن '+e.weight+'%</span></div>':'')+'</div>';
  });
  h+='</section>';
 }
 var lv=levelsOf(c);
 if(lv.items.length>1){
  h+='<section class="card"><div class="sh"><h2>مستويات الصفقة</h2>'+(a&&a.entry&&a.entry.riskPct&&c.kind!=='watch'?'<span class="muted sm">المخاطرة '+a.entry.riskPct+'% من السعر</span>':'')+'</div><div class="rail">';
  lv.items.forEach(function(it){
   var pc=(lv.ent&&it.k!=='e'&&it.k!=='n'&&it.k!=='m')?(it.p-lv.ent)/lv.ent*100:null;
   h+='<div class="lv '+it.k+(it.done?' done':'')+(it.k==='e'?' me':'')+'"><i></i><span>'+esc(it.l)+(it.done?' ✓':'')+'</span><b>'+px(it.p)+'</b><em class="'+(pc==null?'':(it.k==='s'?'neg':'pos'))+'">'+(pc==null?'':sgn(pc,2)+'%')+'</em></div>';
  });
  h+='</div></section>';
 }
 var ev=[];
 (S.alerts||[]).filter(function(x){return x.symbol===c.sym;}).slice(0,4).forEach(function(x){ev.push({t:x.time,x:x.message+' (الدرجة '+x.score+')'});});
 (S.closedPositions||[]).filter(function(q){return q.symbol===c.sym;}).slice(0,3).forEach(function(q){ev.push({t:q.closedAt,x:'أُغلقت صفقة '+sideAr(q.side)+': '+(REASON[q.closeReason]||q.closeReason)+' بصافي '+sgn(q.netPnl)+' USDT.'});});
 ev.sort(function(x,y){return y.t-x.t;});
 h+='<section class="card"><div class="sh"><h2>سجل هذه العملة</h2></div>'+(ev.length?ev.map(function(x){return '<div class="ev"><span class="w">'+ago(x.t)+'</span><span class="t">'+esc(x.x)+'</span></div>';}).join(''):'<div class="empty">لا أحداث لهذه العملة بعد</div>')+'</section></div>';
 box.innerHTML=h;
}
function renderPerf(){
 var p=S.paper,sr=series(RANGE),vals=sr.pts.map(function(x){return x.v;}),st=statsOf(sr.closed),b0=vals[0];
 $('pEq').textContent=fmt(p.equity);var d=vals[vals.length-1]-b0;$('pEqD').textContent=sgn(d/b0*100,1)+'%';$('pEqD').className='num '+cls(d);
 $('pSpan').textContent=sr.closed.length?('من '+new Date(sr.closed[0].openedAt).toLocaleDateString('en-GB')+' · '+st.n+' صفقة'):'';
 if(sr.closed.length){var cv=curve(vals,342,176,b0);$('pChart').innerHTML=cv.svg+'<span class="lb" style="top:calc('+cv.yb.toFixed(1)+'% + 2px)">'+fmt(b0,0)+' بداية</span><span class="lb" style="top:0;inset-inline-start:auto;inset-inline-end:0">أعلى '+fmt(cv.hi)+'</span><span class="lb" style="bottom:0">أدنى '+fmt(cv.lo)+'</span>';}
 else $('pChart').innerHTML='<div class="empty" style="height:176px;display:grid;place-items:center">لا توجد صفقات مغلقة في هذه الفترة</div>';
 var dd=maxDD(vals),share=st.gross>0?Math.round(st.fees/st.gross*100)+'% من الربح الإجمالي':'—';
 var T=[['صافي الربح',sgn(st.net),cls(st.net),'بعد الرسوم'],['الرسوم المدفوعة',fmt(st.fees),'',share],['نسبة الربح',st.n?Math.round(st.wins/st.n*100)+'%':'—','',st.wins+' رابحة من '+st.n],['أقصى تراجع',fmt(dd),'neg',fmt(dd/b0*100,1)+'% من البداية'],['متوسط الربحة',sgn(st.avgW),'pos','للصفقة الرابحة'],['متوسط الخسارة',sgn(st.avgL),'neg','للصفقة الخاسرة']];
 $('pStats').innerHTML=T.map(function(x){return '<div class="stat"><span>'+x[0]+'</span><b class="'+x[2]+'">'+x[1]+'</b><small>'+x[3]+'</small></div>';}).join('');
 /* buckets by score terciles */
 var cl=sr.closed,bk='';
 if(cl.length>=9){
  var sc=cl.map(function(q){return q.score;}).sort(function(a,b){return a-b;}),t1=sc[Math.floor(sc.length/3)],t2=sc[Math.floor(sc.length*2/3)],bins=[];
  if(t2>t1){bins=[{l:'أقل من '+t1,f:function(s){return s<t1;}},{l:t1+(t2-1>t1?' إلى '+(t2-1):''),f:function(s){return s>=t1&&s<t2;}},{l:t2+' فأكثر',f:function(s){return s>=t2;}}];}
  else{bins=[{l:'أقل من '+t1,f:function(s){return s<t1;}},{l:t1+' فأكثر',f:function(s){return s>=t1;}}];}
  var rows=bins.map(function(b){var q=cl.filter(function(x){return b.f(x.score);});return {l:b.l,n:q.length,v:q.reduce(function(s,x){return s+x.netPnl;},0)};});
  var mx=Math.max.apply(null,rows.map(function(r){return Math.abs(r.v);}))||1,best=rows.slice().sort(function(a,b){return b.v-a.v;})[0];
  bk=rows.map(function(r){return '<div class="brow"><div class="l"><b>'+esc(r.l)+'</b><small>'+r.n+' صفقة</small></div><div class="btr"><i style="width:'+Math.max(3,Math.abs(r.v)/mx*100)+'%;background:var(--'+(r.v>=0?'pos':'neg')+')"></i></div><span class="v '+cls(r.v)+'">'+sgn(r.v)+'</span></div>';}).join('');
  $('pBNote').textContent='أفضل نتيجة جاءت من الدرجات «'+best.l+'». '+(cl.length<150?'العيّنة صغيرة ('+cl.length+' صفقة)، فلا تغيّر الإعدادات بناءً عليها وحدها.':'العيّنة معقولة، لكنها ما زالت ظرفاً سوقياً واحداً.');
 }else{bk='<div class="empty">تظهر هذه المقارنة بعد 9 صفقات مغلقة على الأقل</div>';$('pBNote').textContent='';}
 $('pBuckets').innerHTML=bk;
 /* exits */
 var ex={};cl.forEach(function(q){var k=q.closeReason;ex[k]=ex[k]||{n:0,v:0};ex[k].n++;ex[k].v+=q.netPnl;});
 var keys=Object.keys(ex).sort(function(a,b){return ex[b].n-ex[a].n;}),tot=cl.length||1;
 var colr=function(k){return k==='TAKE_PROFIT_3'||k==='STOP_TRAIL'?'var(--pos)':k==='STOP_LOSS'?'var(--neg)':'var(--flat)';};
 $('pExits').innerHTML=keys.length?('<div class="stk">'+keys.map(function(k){return '<i style="width:'+(ex[k].n/tot*100).toFixed(1)+'%;background:'+colr(k)+'"></i>';}).join('')+'</div>'+keys.map(function(k){return '<div class="xrow"><i style="background:'+colr(k)+'"></i><span>'+esc(REASON[k]||k)+'</span><small>'+ex[k].n+' صفقة</small><b class="'+cls(ex[k].v)+'">'+sgn(ex[k].v)+'</b></div>';}).join('')):'<div class="empty">لا صفقات مغلقة</div>';
 /* best / worst */
 var by={};cl.forEach(function(q){by[q.symbol]=(by[q.symbol]||0)+q.netPnl;});
 var arr=Object.keys(by).map(function(k){return {s:base(k),v:by[k]};}).sort(function(a,b){return b.v-a.v;});
 var row=function(x){return '<div><span>'+esc(x.s)+'</span><b class="'+cls(x.v)+'">'+sgn(x.v)+'</b></div>';};
 $('pBest').innerHTML='<h3>الأفضل</h3>'+(arr.filter(function(x){return x.v>0;}).slice(0,3).map(row).join('')||'<div class="muted">—</div>');
 $('pWorst').innerHTML='<h3>الأسوأ</h3>'+(arr.filter(function(x){return x.v<0;}).slice(-3).reverse().map(row).join('')||'<div class="muted">—</div>');
 /* outcomes */
 var o=OUT&&OUT.summary,po='';
 if(o&&o.eligible&&o.eligible['60m']&&o.eligible['60m'].n){var E=o.eligible['60m'],N=o.nearMiss&&o.nearMiss['60m'];
  po='<div class="brow"><div class="l"><b>مؤهلة</b><small>'+E.n+' إشارة</small></div><div class="btr"><i style="width:'+Math.min(100,Math.abs(E.avgPct)*60)+'%;background:var(--'+(E.avgPct>=0?'pos':'neg')+')"></i></div><span class="v '+cls(E.avgPct)+'">'+sgn(E.avgPct,2)+'%</span></div>';
  if(N&&N.n)po+='<div class="brow"><div class="l"><b>قريبة</b><small>'+N.n+' إشارة</small></div><div class="btr"><i style="width:'+Math.min(100,Math.abs(N.avgPct)*60)+'%;background:var(--'+(N.avgPct>=0?'pos':'neg')+')"></i></div><span class="v '+cls(N.avgPct)+'">'+sgn(N.avgPct,2)+'%</span></div>';
  po+='<p class="muted sm" style="margin-top:8px;line-height:1.75">متوسط العائد بعد 60 دقيقة في اتجاه الإشارة، قبل الرسوم والانزلاق (نحو 0.2% ذهاباً وإياباً). نسبة الإصابة للمؤهلة '+E.winRate+'%. القريبة هي الإشارات التي لم تبلغ الحد.</p>';}
 else po='<div class="empty">تتجمع هذه النتائج تلقائياً بعد ساعة من أول إشارات</div>';
 $('pOut').innerHTML=po;
}
function rowTrade(q,closed){
 var up=closed?q.netPnl:q.unrealizedPnl;
 return '<a class="lrow" href="#coin/'+encodeURIComponent(q.symbol)+'"><span class="tag '+(q.side==='LONG'?'pos':'neg')+'">'+sideAr(q.side)+'</span><div class="m"><b>'+esc(base(q.symbol))+'</b><small>'+(closed?esc(REASON[q.closeReason]||q.closeReason)+' · '+ago(q.closedAt):'دخول '+px(q.entry)+' · السعر '+px(q.markPrice)+' · الأهداف '+(q.targetHit||0)+'/3')+'</small></div><span class="p '+cls(up)+'">'+sgn(up)+'</span></a>';
}
function renderLog(){
 $('lOpen').innerHTML=(S.openPositions||[]).map(function(q){return rowTrade(q,false);}).join('')||'<div class="empty">لا توجد صفقات مفتوحة</div>';
 $('lClosed').innerHTML=(S.closedPositions||[]).slice(0,40).map(function(q){return rowTrade(q,true);}).join('')||'<div class="empty">لا توجد صفقات مغلقة</div>';
 $('lAlerts').innerHTML=(S.alerts||[]).slice(0,20).map(function(x){return '<a class="lrow" href="#coin/'+encodeURIComponent(x.symbol)+'"><span class="tag '+(x.side==='LONG'?'pos':'neg')+'">'+sideAr(x.side)+'</span><div class="m"><b>'+esc(base(x.symbol))+' · '+x.score+'/100</b><small>'+esc(x.message)+' · '+ago(x.time)+'</small></div></a>';}).join('')||'<div class="empty">لا توجد إشارات مؤكدة حتى الآن</div>';
}
function renderSet(){
 var ex=S.exchangeStatus||{};
 $('exchList').innerHTML=['Binance','Bybit','OKX','Bitget'].map(function(k){var x=ex[k]||{};return '<span style="display:inline-flex;align-items:center;gap:6px;margin-inline-end:14px"><i class="dot '+(x.online?'on':'off')+'"></i>'+k+(x.online?'':' · '+esc(x.error||'غير متصلة'))+'</span>';}).join('');
}
function renderHeader(){
 var ex=S.exchangeStatus||{},ks=Object.keys(ex),on=ks.filter(function(k){return ex[k].online;}).length;
 $('linkTxt').textContent='المسح يعمل · '+on+' من 4 منصات';
 $('linkDot').className='dot '+(on===4?'on':on>0?'mid':'off');
 $('linkPill').title=ks.filter(function(k){return !ex[k].online;}).map(function(k){return k+': '+(ex[k].error||'');}).join(' | ');
}
function render(){
 if(!S)return;
 renderHeader();
 if(CUR.v==='home')renderHome();else if(CUR.v==='coin')renderCoin();else if(CUR.v==='perf')renderPerf();else if(CUR.v==='log')renderLog();else if(CUR.v==='set')renderSet();
}

/* ---------- routing / state ---------- */
function route(){
 var parts=(location.hash||'#home').replace('#','').split('/'),v=parts[0];
 if(['home','perf','log','set','coin'].indexOf(v)<0)v='home';
 CUR={v:v,sym:parts[1]?decodeURIComponent(parts[1]):null};
 ['home','perf','log','set','coin'].forEach(function(n){$('v-'+n).classList.toggle('on',n===v);});
 document.querySelectorAll('.nav a').forEach(function(a){a.classList.toggle('on',a.getAttribute('data-v')===(v==='coin'?'home':v));});
 window.scrollTo(0,0);render();
}
window.addEventListener('hashchange',route);
function setMode(m){ROOT.setAttribute('data-mode',m);lsSet('cs-mode',m);$('mSimple').setAttribute('aria-pressed',m==='simple');$('mAdv').setAttribute('aria-pressed',m==='adv');render();}
$('mSimple').onclick=function(){setMode('simple');};$('mAdv').onclick=function(){setMode('adv');};
$('themeBtn').onclick=function(){var t=ROOT.getAttribute('data-theme')==='light'?'dark':'light';ROOT.setAttribute('data-theme',t);lsSet('cs-theme',t);var m=document.querySelector('meta[name=theme-color]');if(m)m.setAttribute('content',t==='light'?'#F4F0E8':'#0B0D12');};
document.querySelectorAll('.chipb').forEach(function(b){b.onclick=function(){RANGE=b.getAttribute('data-r');document.querySelectorAll('.chipb').forEach(function(x){x.classList.toggle('on',x===b);});render();};});
async function load(){try{var r=await fetch('/api/state',{cache:'no-store'});S=await r.json();render();}catch(e){$('linkTxt').textContent='تعذر الاتصال';$('linkDot').className='dot off';}}
function loadOut(){fetch('/api/outcomes',{cache:'no-store'}).then(function(r){return r.json();}).then(function(o){OUT=o;if(CUR.v==='perf')render();}).catch(function(){});}
function bk(){fetch('/api/backup',{cache:'no-store'}).then(function(r){return r.json();}).then(function(b){var e=$('bkStatus');if(!e)return;e.className='muted sm msg';if(!b.enabled){e.textContent='النسخ الاحتياطي الدائم: غير مفعّل (البيانات تضيع عند كل نشر)';e.style.color='var(--sig)';return;}if(b.lastError){e.textContent='النسخ الاحتياطي: خطأ - '+b.lastError;e.style.color='var(--neg)';return;}e.textContent=b.lastOkAt?('النسخ الاحتياطي الدائم: مفعّل · آخر نسخة '+tm(b.lastOkAt)):'النسخ الاحتياطي الدائم: مفعّل · بانتظار أول نسخة';e.style.color='var(--pos)';}).catch(function(){});}
(function(){var m=ROOT.getAttribute('data-mode');$('mSimple').setAttribute('aria-pressed',m==='simple');$('mAdv').setAttribute('aria-pressed',m==='adv');})();
route();load();setInterval(load,5000);loadOut();setInterval(loadOut,60000);bk();setInterval(bk,60000);
</script>
<script>
(function(){
 var box=document.getElementById('cfgForm');if(!box)return;
 function q(t){return String(t==null?'':t).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
 function msg(t,ok){var m=document.getElementById('cfgMsg');m.textContent=t;m.className='muted sm msg '+(ok?'ok':'err');}
 function post(url,body){body.token=document.getElementById('cfgToken').value;
  return fetch(url,{method:'POST',headers:{'Content-Type':'application/json','X-Sniper':'1'},body:JSON.stringify(body)}).then(function(r){return r.json();});}
 function load(){return fetch('/api/settings',{cache:'no-store'}).then(function(r){return r.json();}).then(function(s){
  var g={};s.schema.forEach(function(f){(g[f.group]=g[f.group]||[]).push(f);});
  var h='';Object.keys(g).forEach(function(k){h+='<div class="cfgg"><b>'+q(k)+'</b>';
   g[k].forEach(function(f){h+='<label class="cfgl"><span>'+q(f.label)+'</span><input class="cfgi" data-k="'+q(f.key)+'" data-t="'+q(f.type)+'" '+(f.type==='text'?'type="text"':'type="number" min="'+f.min+'" max="'+f.max+'" step="'+f.step+'"')+' value="'+q(f.value)+'"></label>';});
   h+='</div>';});
  box.innerHTML=h;
  document.getElementById('cfgAuth').style.display=s.authRequired?'block':'none';
  document.getElementById('cfgBalInfo').textContent='الرصيد الحالي: '+Number(s.balance).toLocaleString('en-US',{maximumFractionDigits:2})+' · الابتدائي: '+Number(s.startingBalance).toLocaleString('en-US',{maximumFractionDigits:2})+(s.authRequired?'':' · تنبيه: لا يوجد رمز إدارة، أي شخص لديه الرابط يستطيع التعديل');
 });}
 document.getElementById('cfgSaveBtn').onclick=function(){
  var v={};box.querySelectorAll('.cfgi').forEach(function(i){v[i.getAttribute('data-k')]=i.value;i.classList.remove('bad');});
  post('/api/settings',{values:v}).then(function(r){
   if(r.error){msg(r.error,false);return;}
   var bad=Object.keys(r.errors||{});
   bad.forEach(function(k){var i=box.querySelector('[data-k="'+k+'"]');if(i)i.classList.add('bad');});
   if(bad.length)msg('بعض القيم مرفوضة: '+bad.map(function(k){return k+' ('+r.errors[k]+')';}).join('، '),false);
   else msg('تم الحفظ ('+Object.keys(r.applied||{}).length+' تغيير)',true);
  }).catch(function(){msg('تعذر الاتصال',false);});};
 document.getElementById('cfgAdjBtn').onclick=function(){
  var a=document.getElementById('cfgAmt').value;if(!a){msg('أدخل المبلغ',false);return;}
  post('/api/adjust-balance',{amount:a}).then(function(r){if(r.ok){msg('تم تعديل الرصيد',true);document.getElementById('cfgAmt').value='';load();}else msg(r.error||'فشل',false);});};
 document.getElementById('cfgResetBtn').onclick=function(){
  var b=document.getElementById('cfgBal').value;if(!b){msg('أدخل الرصيد الجديد',false);return;}
  if(!confirm('سيتم مسح الصفقات المفتوحة والمغلقة وإعادة المحفظة. متأكد؟'))return;
  post('/api/reset',{startingBalance:b}).then(function(r){if(r.ok){msg('تمت إعادة الضبط',true);load();}else msg(r.error||'فشل',false);});};
 load();
})();
</script></body></html>`;

const server=http.createServer((req,res)=>{
  const url=new URL(req.url,`http://${req.headers.host||'localhost'}`);
  if(req.method==='POST'&&['/api/settings','/api/reset','/api/adjust-balance'].includes(url.pathname)) return handlePost(req,res,url);
  if((req.method==='GET'||req.method==='HEAD')&&url.pathname==='/api/state'){
    return sendJson(res,200,{
      mode:state.mode,startedAt:state.startedAt,lastUpdate:state.lastUpdate,updating:state.updating,
      exchangeStatus:state.exchangeStatus,markets:state.markets,signals:state.signals,
      alerts:state.alerts,analyses:state.analyses||[],openPositions:state.openPositions,
      closedPositions:state.closedPositions,engineHealth:state.engineHealth,
      paper:state.paper,settings:state.settings,errors:state.errors.slice(0,20)
    });
  }
  if((req.method==='GET'||req.method==='HEAD')&&url.pathname==='/api/settings') return sendJson(res,200,settingsView());
  if((req.method==='GET'||req.method==='HEAD')&&url.pathname==='/api/export'){
    const body=JSON.stringify(exportView(),null,2);
    res.writeHead(200,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','Content-Disposition':`attachment; filename="coin-sniper-export-${new Date().toISOString().slice(0,16).replace(/[:T]/g,'-')}.json"`});
    return res.end(body);
  }
  if((req.method==='GET'||req.method==='HEAD')&&url.pathname==='/api/log'){
    const lim=clamp(Number(url.searchParams.get('limit'))||2000,1,20000);
    let txt=''; try{ txt=fs.readFileSync(CONFIG.logFile,'utf8'); }catch(e){}
    const lines=txt.split('\n').filter(Boolean).slice(-lim).join('\n')+'\n';
    res.writeHead(200,{'Content-Type':'text/plain; charset=utf-8','Cache-Control':'no-store','Content-Disposition':'attachment; filename="coin-sniper-log.jsonl"'});
    return res.end(lines);
  }
  if((req.method==='GET'||req.method==='HEAD')&&url.pathname==='/api/backup') return sendJson(res,200,{enabled:BACKUP.enabled,lastOkAt:BACKUP.lastOkAt,lastError:BACKUP.lastError,lastRestore:BACKUP.lastRestore});
  if((req.method==='GET'||req.method==='HEAD')&&url.pathname==='/api/outcomes') return sendJson(res,200,{summary:outcomeSummary(),recent:outcomes.slice(0,50),pending:pendingOutcomes});
  if((req.method==='GET'||req.method==='HEAD')&&url.pathname==='/health') return sendJson(res,200,{ok:true,mode:'PAPER_ONLY',lastUpdate:state.lastUpdate});
  if((req.method==='GET'||req.method==='HEAD')&&(url.pathname==='/'||url.pathname==='/index.html')){
    res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store'});return res.end(html);
  }
  return sendJson(res,404,{error:'Not found'});
});

if (require.main === module) server.listen(CONFIG.port, async () => {
  console.log(`COIN SNIPER V2 running on http://localhost:${CONFIG.port}`);
  console.log('PAPER ONLY: no API keys, no private endpoints, no real order functions.');
  console.log(BACKUP.enabled ? 'GitHub backup: ENABLED' : 'GitHub backup: disabled (set GITHUB_TOKEN and BACKUP_REPO to keep data across deploys)');
  await restoreFromGithub();
  if (BACKUP.enabled) setInterval(backupNow, 10 * 60_000);
  loadSettings();
  loadState();
  logLine({ type:'start', version:'2.1', config:{ minScore:CONFIG.paper.minScore, nearMissScore:CONFIG.nearMissScore } });
  (async function loop(){ await refresh(); setTimeout(loop, CONFIG.refreshMs); })();
});

process.on('SIGTERM', async () => {   // Render sends SIGTERM before every deploy/restart
  try { await Promise.race([backupNow(), sleep(8000)]); } catch (e) { /* ignore */ }
  process.exit(0);
});
process.on('unhandledRejection',e=>console.error('Unhandled rejection:',e));
process.on('uncaughtException',e=>console.error('Uncaught exception:',e));

module.exports = { trackCandidate, updateOutcomes, pendingOutcomes, outcomes, engineDirs, migrateSettings, SETTINGS_VERSION, pickCandidates, updateHeat, heatHist, firstSeen, getJson, hostCooldown, BACKUP, backupNow, restoreFromGithub, buildSnapshot, parseKlines, parseTradeRows, parseBook, parseOpenInterest, openPaperPosition, closePaperPosition, markToMarket, managePaperPositions, state, CONFIG };
