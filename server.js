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
  maxMarkets: 100,
  requestTimeoutMs: 9000,
  requestGapMs: 120,
  paper: {
    startingBalance: 1000,
    riskPct: 0.5,          // risk budget per simulated position
    maxOpenPositions: 5,
    maxConcurrentPerSymbol: 1,
    feeRate: 0.0005,       // 0.05% each side, configurable approximation
    slippageBps: 5,        // 0.05% simulated slippage
    maxLeverage: 3,
    minScore: Number(process.env.MIN_SCORE || 70),
    minStopPct: 0.6,       // round-trip cost (~0.2%) must stay ~1/3 of 1R or less
    maxDailyLossPct: 3     // stop opening new paper trades after this daily loss (% of start balance)
  },
  logFile: process.env.LOG_FILE || path.join(__dirname, 'coin-sniper-log.jsonl'),
  settingsFile: process.env.SETTINGS_FILE || path.join(__dirname, 'coin-sniper-settings.json'),
  excludeSymbols: process.env.EXCLUDE_SYMBOLS || '',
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
    const cfg = JSON.stringify(Object.fromEntries(SETTINGS.map(f => [f.key, f.get()])), null, 2);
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
const NON_CRYPTO = new Set(('XAU,XAG,XPT,XPD,PAXG,XAUT,NVDA,NVDAUSDT,SOXL,SOXS,SNDK,MU,TSLA,AAPL,MSFT,GOOGL,AMZN,AMD,INTC,PLTR,MSTR,CRCL,HOOD,QQQ,SPY,TQQQ,SQQQ,'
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
function whaleRadar(trades) {
  if (!trades.length) return { score:0, bias:'unknown', largeTrades:0, buyUsd:0, sellUsd:0, largestUsd:0, note:'بيانات الصفقات غير متاحة' };
  const sizes = trades.map(t => t.usd);
  const typical = median(sizes);
  const threshold = Math.max(typical * 8, 25000);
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

function closePaperPosition(p, exitPrice, reason) {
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
      closePaperPosition(p, exit, p.targetHit >= 1 ? 'STOP_BREAKEVEN' : 'STOP_LOSS');
      continue;
    }
    while (p.targets[p.targetHit] && (isLong ? hi >= p.targets[p.targetHit] : lo <= p.targets[p.targetHit])) {
      const target = p.targets[p.targetHit];
      p.targetHit++;
      p.lastTargetHitAt = Date.now();
      if (p.targetHit >= p.targets.length) { closePaperPosition(p, target, 'TAKE_PROFIT_3'); break; }
      if (p.targetHit === 1) {
        // Break-even including round-trip fees. The new stop is only checked from the next window on.
        const fees = 2 * CONFIG.paper.feeRate;
        p.stop = isLong ? p.entry * (1 + fees) : p.entry * (1 - fees);
      }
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
  pendingOutcomes.push(rec);
  logLine({ type: 'candidate', ...rec });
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
    if (CONFIG.outcomeChecksMin.every(min => rec.returns[min] !== undefined)) {
      pendingOutcomes.splice(pendingOutcomes.indexOf(rec), 1);
      outcomes.unshift(rec);
      logLine({ type: 'outcome', id: rec.id, symbol: rec.symbol, side: rec.side, eligible: rec.eligible, score: rec.score, returns: rec.returns });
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
  const whale=whaleRadar(trades);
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

async function refresh() {
  if (state.updating) return;
  state.updating=true;
  try {
    const tickers=await fetchTickers();
    state.markets=aggregateTickers(tickers);
    await managePaperPositions();

    // Rank symbols by cross-exchange volume and activity; limit deep scans to control rate limits.
    const candidates=state.markets.slice(0,CONFIG.detailSymbols);
    const analyses=[];
    for (const t of candidates) {
      try {
        const a=await analyzeSymbol(t);
        if (a) analyses.push(a);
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
  { key:'minScore', group:'الإشارات', label:'أدنى درجة لإشارة مؤهلة', min:30, max:95, step:1, int:true, get:()=>P.minScore, set:v=>{ P.minScore=v; state.settings.minScore=v; } },
  { key:'nearMissScore', group:'الإشارات', label:'أدنى درجة لتسجيل فرصة قريبة', min:0, max:90, step:1, int:true, get:()=>CONFIG.nearMissScore, set:v=>{ CONFIG.nearMissScore=v; } },
  { key:'refreshSec', group:'المسح', label:'فاصل التحديث (ثانية)', min:15, max:300, step:5, int:true, get:()=>Math.round(CONFIG.refreshMs/1000), set:v=>{ CONFIG.refreshMs=v*1000; state.settings.refreshMs=CONFIG.refreshMs; } },
  { key:'detailSymbols', group:'المسح', label:'عدد العملات للتحليل التفصيلي', min:4, max:30, step:1, int:true, get:()=>CONFIG.detailSymbols, set:v=>{ CONFIG.detailSymbols=v; } },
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
    const all = Object.fromEntries(SETTINGS.map(f => [f.key, f.get()]));
    try { fs.writeFileSync(CONFIG.settingsFile, JSON.stringify(all, null, 2)); } catch (e) { /* disk may be read-only */ }
    logLine({ type:'settings_change', applied });
  }
  return { applied, errors };
}

function loadSettings() {
  try { applySettings(JSON.parse(fs.readFileSync(CONFIG.settingsFile, 'utf8')), false); console.log('Settings restored from', CONFIG.settingsFile); }
  catch (e) { /* none saved yet */ }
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

const html=`<!doctype html><html lang="ar" dir="rtl"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>قنّاص العملات V2.1</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Noto+Kufi+Arabic:wght@500;600;700;800&family=Tajawal:wght@400;500;700&family=Chakra+Petch:wght@500;600;700&display=swap">
<style>
:root{--bg:#050a12;--panel:#08111d;--line:#16273a;--muted:#8ea3b8;--text:#dbe7f2;--acc:#34d6f5;--amber:#ffc457;--green:#7cf29a;--red:#ff7d8f}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);background-image:linear-gradient(rgba(52,214,245,.045) 1px,transparent 1px),linear-gradient(90deg,rgba(52,214,245,.045) 1px,transparent 1px);background-size:40px 40px;color:var(--text);font-family:'Tajawal',system-ui,-apple-system,"Segoe UI",Tahoma,Arial,sans-serif;font-size:15px;line-height:1.65}
.wrap{max-width:1280px;margin:0 auto;padding:0 24px}
.hud{font-family:'Chakra Petch',ui-monospace,Menlo,monospace;direction:ltr;unicode-bidi:isolate;letter-spacing:.02em}
.kufi{font-family:'Noto Kufi Arabic','Tajawal',sans-serif}
header.top{padding:22px 0 18px;border-bottom:1px solid var(--line)}
.top .in{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:14px 24px}
.brand{display:flex;align-items:center;gap:14px}.brand h1{margin:0;font-size:24px;font-weight:800;line-height:1.25}
.brand .sub{font-size:11px;color:var(--muted);letter-spacing:.22em}
.chips{display:flex;flex-wrap:wrap;align-items:center;gap:8px}
.chip{font-size:12px;border:1px solid var(--line);background:#08111d;border-radius:3px;padding:5px 11px;display:inline-flex;align-items:center;gap:7px}
.chip.paper{color:var(--amber);border-color:#6b4a12;background:#1a1407;font-weight:600}
.dot{width:8px;height:8px;border-radius:50%;background:#5b7a95;display:inline-block}.dot.on{background:var(--green)}.dot.off{background:var(--red)}
.hero{display:flex;flex-wrap:wrap;gap:20px;margin-top:22px;align-items:stretch}
.card{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:20px;min-width:0}
.card h2,.panel h2{font-family:'Noto Kufi Arabic','Tajawal',sans-serif;font-size:18px;font-weight:700;margin:0}
.rowhead{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:baseline;gap:6px;margin-bottom:12px}
.hint{font-size:12px;color:var(--muted)}
.radar{flex:1.35 1 520px}
.radar svg{display:block;width:100%;max-width:520px;height:auto;margin:0 auto}
.sweep{transform-box:view-box;transform-origin:50% 50%;animation:spin 7s linear infinite}
.ping{transform-box:fill-box;transform-origin:center;animation:ping 2.4s ease-out infinite}
@keyframes spin{to{transform:rotate(360deg)}}
@keyframes ping{0%{transform:scale(1);opacity:.9}100%{transform:scale(3.2);opacity:0}}
@media (prefers-reduced-motion: reduce){.sweep,.ping{animation:none}.ping{opacity:.35}}
.side{flex:1 1 360px;display:flex;flex-direction:column;gap:16px;min-width:0}
.kpis{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}
.kpi{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:14px 18px}
.kpi .k{font-size:12px;color:var(--muted)}.kpi .v{font-size:32px;font-weight:700;line-height:1.2}
.track{height:8px;background:#101e2e;border-radius:2px;position:relative;direction:ltr;margin-top:14px}
.track .fill{height:100%;background:var(--acc);border-radius:2px}
.track .mark{position:absolute;top:-5px;width:2px;height:18px;background:var(--amber)}
.scale{display:flex;justify-content:space-between;font-size:11px;color:var(--muted);margin-top:8px;direction:ltr}
.engines{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(170px,100%),1fr));gap:16px}
.eng{display:flex;flex-direction:column;align-items:center;text-align:center;gap:6px}
.eng b{font-weight:700}.eng span{font-size:12px;color:var(--muted)}
.targets{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(250px,100%),1fr));gap:14px}
.tg{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:16px 18px}
.tg.top{border-color:#1b4a5c}
.tg .hd{display:flex;justify-content:space-between;align-items:flex-start}
.tg .sym{font-size:20px;font-weight:700}.tg .px{font-size:13px;color:var(--muted)}.tg .sc{font-size:30px;font-weight:700;line-height:1}
.br{display:flex;align-items:center;gap:8px;font-size:12px;color:var(--muted);margin-top:7px}
.br .l{width:44px}.br .b{flex:1;height:4px;background:#101e2e}.br .b i{display:block;height:100%}.br .n{width:24px;color:var(--text)}
.dec{margin-top:12px;font-size:12px;font-weight:700}
.sec{margin-top:20px}
.bottom{display:flex;flex-wrap:wrap;gap:16px;margin-top:20px;align-items:stretch}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:20px 22px;margin:16px 0}
.bottom .card{flex:1 1 340px}
.small{color:var(--muted);font-size:12px;line-height:1.7}
.empty{border:1px dashed #1b3550;border-radius:6px;padding:22px 14px;text-align:center;color:#c4d3e1;font-size:14px}
.alert{padding:10px 12px;border:1px solid var(--line);border-radius:6px;background:#0a1624;margin:8px 0}
.long{color:var(--green)}.short{color:var(--red)}.up{color:var(--green)}.down{color:var(--red)}
.tw{overflow-x:auto}
table.tb{width:100%;border-collapse:collapse;min-width:620px}
.tb th{font-size:12px;font-weight:500;color:var(--muted);text-align:right;padding:8px;border-bottom:1px solid var(--line);white-space:nowrap}
.tb td{padding:9px 8px;border-bottom:1px solid #0f1e30;font-size:13px;white-space:nowrap;text-align:right}
.pill{font-size:12px;border-radius:4px;padding:8px 12px;background:#0c1a2a;border:1px solid #1b3550;text-decoration:none;display:inline-block}
.foot{padding:12px 0 36px;color:var(--muted);font-size:12px;line-height:1.9;max-width:900px}
.panel .cfgg{max-width:680px}
.sub2{font-size:13px;margin:10px 0 6px;color:var(--muted)}
@media(max-width:600px){.wrap{padding:0 14px}.brand h1{font-size:20px}.kpi .v{font-size:26px}}
</style></head><body>
<header class="top"><div class="wrap in">
<div class="brand">
<svg width="40" height="40" viewBox="0 0 40 40" fill="none" stroke="#34d6f5" stroke-width="1.8" aria-hidden="true"><circle cx="20" cy="20" r="14"/><circle cx="20" cy="20" r="6"/><path d="M20 2v10M20 28v10M2 20h10M28 20h10"/></svg>
<div><h1 class="kufi">قنّاص العملات</h1><div class="sub hud">SNIPER RADAR · V2.1</div></div>
</div>
<div class="chips"><span class="chip paper hud">PAPER ONLY</span><span id="exch" class="chip hud"></span><span class="chip hud" id="linkChip" style="color:var(--acc)">LINK —</span></div>
</div></header>
<main class="wrap">

<div class="hero">
<section class="card radar">
<div class="rowhead"><h2>خريطة الفرص</h2><span class="hint">كلما اقتربت العملة من المركز ارتفعت درجتها</span></div>
<svg viewBox="0 0 520 520" role="img" aria-label="رادار يعرض العملات حسب درجة العقل">
<defs><linearGradient id="sw" x1="1" y1="0" x2="0" y2="0"><stop offset="0" stop-color="#34d6f5" stop-opacity="0"/><stop offset="1" stop-color="#34d6f5" stop-opacity=".42"/></linearGradient></defs>
<circle cx="260" cy="260" r="240" fill="#060e18" stroke="#1b3550" stroke-width="1.2"/>
<circle cx="260" cy="260" r="168" fill="none" stroke="#16273a"/>
<circle cx="260" cy="260" r="120" fill="none" stroke="#16273a"/>
<circle id="zone" cx="260" cy="260" r="72" fill="#1a1407" fill-opacity=".55" stroke="#ffc457" stroke-width="1.2" stroke-dasharray="5 5"/>
<path d="M260 20V500M20 260H500" stroke="#16273a"/><path d="M90.3 90.3 429.7 429.7M429.7 90.3 90.3 429.7" stroke="#101e2e"/>
<text id="zoneTxt" x="260" y="204" text-anchor="middle" fill="#ffc457" font-size="10" font-family="Chakra Petch, sans-serif" letter-spacing="2">SIGNAL ZONE 70</text>
<text x="266" y="148" fill="#8ea3b8" font-size="10" font-family="Chakra Petch, sans-serif">50</text>
<text x="266" y="100" fill="#8ea3b8" font-size="10" font-family="Chakra Petch, sans-serif">30</text>
<g class="sweep"><path d="M260 260 L260 20 A240 240 0 0 0 76.2 105.7 Z" fill="url(#sw)"/><line x1="260" y1="260" x2="260" y2="20" stroke="#34d6f5" stroke-width="1.6" stroke-opacity=".9"/></g>
<circle cx="260" cy="260" r="3" fill="#34d6f5"/>
<g id="blips"></g>
</svg>
</section>
<div class="side">
<div class="kpis">
<div class="kpi"><div class="k">العملات المراقبة</div><div class="v hud" id="marketsN">—</div></div>
<div class="kpi"><div class="k">إشارات المحاكاة</div><div class="v hud" id="signalsN">—</div></div>
<div class="kpi"><div class="k">المنصات المتصلة</div><div class="v hud" id="onlineN" style="color:var(--acc)">—</div></div>
<div class="kpi"><div class="k">آخر تحديث</div><div class="v hud" id="updated" style="font-size:26px">—</div></div>
</div>
<div class="card">
<div class="hud small" style="letter-spacing:.2em">STATUS</div>
<div class="kufi" id="stDecision" style="font-size:22px;font-weight:700;margin:4px 0 8px;color:var(--amber)">جارٍ الاتصال</div>
<div id="stText" style="font-size:14px;color:#c4d3e1">بانتظار أول دورة تحليل.</div>
<div class="track"><div class="fill" id="stFill" style="width:0%"></div><div class="mark" id="stMark" style="left:70%"></div></div>
<div class="scale hud"><span>0</span><span id="stMin" style="color:var(--amber)">70</span><span>100</span></div>
</div>
<div class="card">
<h2 style="font-size:16px;margin-bottom:10px">المحفظة الافتراضية</h2>
<div style="display:flex;align-items:baseline;gap:8px"><span class="hud" id="equity" style="font-size:30px;font-weight:700">—</span><span class="hud hint">USDT</span></div>
<div style="display:flex;flex-wrap:wrap;gap:6px 18px;font-size:13px;color:var(--muted);margin-top:6px">
<span>الرصيد <span class="hud" id="balance" style="color:var(--text)">—</span></span>
<span>محققة <span class="hud" id="realized" style="color:var(--text)">—</span></span>
<span>عائمة <span class="hud" id="unrealized" style="color:var(--text)">—</span></span>
</div>
<div class="small" id="openCount" style="margin-top:6px"></div>
</div>
</div>
</div>

<section class="card sec">
<div class="rowhead"><h2>المحركات الستة</h2><span class="hint" id="engSub">قراءة كل محرك على أعلى عملة</span></div>
<div class="engines" id="engines"></div>
</section>

<section class="sec">
<div class="rowhead"><h2 class="kufi" style="font-size:18px">الأهداف المرصودة</h2><span class="hint">تقييم للأدلة وليس احتمال ربح</span></div>
<div class="targets" id="targets"><div class="empty" style="grid-column:1/-1">بانتظار التحليل التفصيلي...</div></div>
</section>

<div class="bottom">
<section class="card"><h2 style="font-size:16px;margin-bottom:12px">تنبيهات القنّاص</h2><div id="alerts"><div class="empty">لا توجد إشارات مؤكدة حتى الآن</div></div></section>
<section class="card" style="flex:2 1 520px"><h2 style="font-size:16px;margin-bottom:6px">الصفقات الافتراضية</h2>
<div class="sub2">المفتوحة</div>
<div class="tw"><table class="tb"><thead><tr><th>العملة</th><th>الاتجاه</th><th>الدخول</th><th>السعر</th><th>الستوب</th><th>الهدف التالي</th><th>عائم</th></tr></thead><tbody id="positions"></tbody></table></div>
<div class="empty" id="posEmpty" style="margin-top:8px">لا توجد صفقات مفتوحة</div>
<div class="sub2">المغلقة</div>
<div class="tw"><table class="tb"><thead><tr><th>العملة</th><th>الاتجاه</th><th>الدخول</th><th>الخروج</th><th>السبب</th><th>الصافي</th></tr></thead><tbody id="closed"></tbody></table></div>
<div class="empty" id="clEmpty" style="margin-top:8px">لا توجد صفقات مغلقة</div>
</section>
</div>

<section class="panel"><h2>إعدادات المحاكاة</h2>
<style>.cfgg{margin:10px 0;padding:10px;border:1px solid var(--line);border-radius:9px;background:#0b131d}.cfgl{display:flex;justify-content:space-between;align-items:center;gap:8px;margin:8px 0;font-size:12px}.cfgi{width:130px;direction:ltr;background:#111a25;color:#edf4fb;border:1px solid var(--line);border-radius:7px;padding:8px;font-size:14px}.cfgi.bad{border-color:#ff657c}.cbtn{background:#1d3345;color:#cfe6ff;border:1px solid #2c4a66;border-radius:9px;padding:9px 14px;font-size:13px;cursor:pointer}.cbtn.main{background:#0d2a22;border-color:#176b50;color:#62e8b2}.cbtn.warn{background:#2a1218;border-color:#6b1d2c;color:#ff9aa9}</style>
<div class="cfgg"><b>الرصيد</b>
<div class="small" id="cfgBalInfo"></div>
<label class="cfgl"><span>تعديل الرصيد: مبلغ (+ إيداع / - سحب)</span><input class="cfgi" id="cfgAmt" type="number" step="any" placeholder="مثال: 500 أو -200"></label>
<button class="cbtn" id="cfgAdjBtn">تنفيذ</button>
<label class="cfgl"><span>إعادة ضبط المحفظة برصيد ابتدائي جديد</span><input class="cfgi" id="cfgBal" type="number" min="10" step="any" placeholder="1000"></label>
<button class="cbtn warn" id="cfgResetBtn">إعادة ضبط (تمسح الصفقات)</button></div>
<div id="cfgForm"></div>
<div class="cfgg" id="cfgAuth" style="display:none"><label class="cfgl"><span>رمز الإدارة</span><input class="cfgi" id="cfgToken" type="password" autocomplete="off"></label></div>
<button class="cbtn main" id="cfgSaveBtn">حفظ الإعدادات</button>
<div class="small" id="cfgMsg" style="margin-top:8px"></div>
<div class="small">التغييرات تسري على الصفقات الجديدة فقط. على الخطة المجانية قد تعود الإعدادات للافتراضي بعد إعادة التشغيل (يمكن تثبيتها بمتغيرات البيئة).</div></section>
<section class="panel"><h2>الإعدادات والسجلات</h2><div class="small" id="bkStatus" style="margin-bottom:8px"></div><div class="small">للمراجعة: حمّل الملفات وأرسلها لي. على الخطة المجانية تُمسح الملفات عند إعادة التشغيل، فحمّلها بانتظام.</div><div style="margin-top:10px;display:flex;gap:8px;flex-wrap:wrap"><a class="pill" style="padding:8px 12px;color:#63adff" href="/api/export">⬇ تصدير الحالة الكاملة</a><a class="pill" style="padding:8px 12px;color:#63adff" href="/api/log">⬇ سجل الأحداث</a><a class="pill" style="padding:8px 12px;color:#63adff" href="/api/settings" target="_blank">⚙ الإعدادات</a><a class="pill" style="padding:8px 12px;color:#63adff" href="/api/outcomes" target="_blank">📊 نتائج الفرص</a></div></section>
<div class="foot">تنبيه تقني: هذه منظومة تجريبية تعتمد واجهات REST العامة وقد تتأخر أو تُرفض بعض الطلبات بسبب حدود المنصات. رادار الحيتان يرصد صفقات كبيرة نسبياً ولا يكشف هوية المتداول. محرك التصفية يستخدم التمويل والفائدة المفتوحة كسياق ولا يدّعي امتلاك تدفق تصفيات موحد. نتائج Paper Trading تقريبية ولا تثبت ربحية مستقبلية.</div>
</main>
<script>
var $=function(id){return document.getElementById(id);};
var fmt=function(x,d){return Number(x||0).toLocaleString('en-US',{maximumFractionDigits:d==null?2:d});};
var tm=function(x){return x?new Date(x).toLocaleTimeString('en-GB'):'—';};
var esc=function(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});};
var ACC='#34d6f5',AMB='#ffc457',GRN='#7cf29a';
function hash(str){var h=0;for(var i=0;i<str.length;i++){h=(h*31+str.charCodeAt(i))|0;}return Math.abs(h);}
function rad(score){return 240-2.4*Math.max(0,Math.min(100,score));}
function base(sym){return String(sym).replace(/USDT$/,'');}
function tone(score,min){return score>=min?GRN:score>=35?ACC:score>=25?'#7fb3d6':'#5b7a95';}
function placeBlips(list){
 var placed=[],out=[];
 list.slice().sort(function(a,b){return a.symbol<b.symbol?-1:1;}).forEach(function(a){
  var r=rad(a.brain.score),ang=hash(a.symbol)%360;
  for(var t=0;t<14;t++){
   var rr=ang*Math.PI/180,x=260+r*Math.sin(rr),y=260-r*Math.cos(rr);
   var clash=placed.some(function(p){return Math.hypot(p.x-x,p.y-y)<46;});
   if(!clash||t===13){placed.push({x:x,y:y});out.push({a:a,x:x,y:y});break;}
   ang=(ang+23)%360;
  }
 });
 return out;
}
function drawRadar(list,min,topSym){
 var h='';
 placeBlips(list.slice(0,14)).forEach(function(p){
  var a=p.a,sym=base(a.symbol),top=a.symbol===topSym,elig=a.brain.eligible,c=elig?GRN:top?ACC:tone(a.brain.score,min);
  var side=p.x<260?'end':'start';if(p.x>410)side='end';if(p.x<110)side='start';
  var tx=side==='start'?p.x+12:p.x-12;
  if(top)h+='<circle class="ping" cx="'+p.x.toFixed(1)+'" cy="'+p.y.toFixed(1)+'" r="6" fill="none" stroke="'+c+'" stroke-width="1.5"/>';
  h+='<circle cx="'+p.x.toFixed(1)+'" cy="'+p.y.toFixed(1)+'" r="'+(top?6:4.5)+'" fill="'+c+'"/>';
  h+='<text x="'+tx.toFixed(1)+'" y="'+(p.y-3).toFixed(1)+'" text-anchor="'+side+'" fill="#dbe7f2" font-size="'+(top?14:12)+'" font-weight="700" font-family="Chakra Petch, sans-serif">'+esc(sym)+'</text>';
  h+='<text x="'+tx.toFixed(1)+'" y="'+(p.y+11).toFixed(1)+'" text-anchor="'+side+'" fill="#8ea3b8" font-size="11" font-family="Chakra Petch, sans-serif">'+a.brain.score+'</text>';
 });
 $('blips').innerHTML=h;
}
function ring(val,color,label){
 var d=(Math.max(0,Math.min(100,val))*2.513).toFixed(1);
 return '<svg width="96" height="96" viewBox="0 0 96 96" role="img" aria-label="'+esc(label)+' '+val+'"><circle cx="48" cy="48" r="40" fill="none" stroke="#101e2e" stroke-width="8"/><circle cx="48" cy="48" r="40" fill="none" stroke="'+color+'" stroke-width="8" stroke-linecap="round" stroke-dasharray="'+d+' 251.3" transform="rotate(-90 48 48)"/><text x="48" y="55" text-anchor="middle" fill="#dbe7f2" font-size="22" font-weight="700" font-family="Chakra Petch, sans-serif">'+val+'</text></svg>';
}
function bar(label,v,c){return '<div class="br"><span class="l">'+label+'</span><span class="b"><i style="width:'+Math.max(0,Math.min(100,v))+'%;background:'+c+'"></i></span><span class="n hud">'+v+'</span></div>';}
function render(s){
 var an=s.analyses||[],min=(s.settings&&s.settings.minScore)||70,top=an[0];
 $('marketsN').textContent=s.markets.length;$('signalsN').textContent=s.signals.length;
 var on=Object.values(s.exchangeStatus||{}).filter(function(x){return x.online;}).length;
 $('onlineN').textContent=on+'/4';$('linkChip').textContent='LINK '+on+'/4';$('updated').textContent=tm(s.lastUpdate);
 $('exch').innerHTML=['Binance','Bybit','OKX','Bitget'].map(function(k){var x=(s.exchangeStatus||{})[k]||{};return '<span title="'+esc(x.error||'')+'" style="display:inline-flex;align-items:center;gap:5px;margin-inline-end:8px"><i class="dot '+(x.online?'on':'off')+'"></i>'+k+'</span>';}).join('');
 $('zone').setAttribute('r',rad(min).toFixed(1));$('zoneTxt').setAttribute('y',(260-rad(min)+16).toFixed(1));$('zoneTxt').textContent='SIGNAL ZONE '+min;
 drawRadar(an,min,top&&top.symbol);
 var elig=an.filter(function(a){return a.brain.eligible;});
 var dec=$('stDecision');
 if(elig.length){dec.textContent='إشارة: '+base(elig[0].symbol)+' '+elig[0].entry.side;dec.style.color=GRN;}
 else{dec.textContent=top?'انتظار':'جارٍ التحليل';dec.style.color=AMB;}
 $('stText').innerHTML=top?('أقرب هدف <b class="hud" style="color:'+ACC+'">'+esc(base(top.symbol))+'</b> بدرجة <b class="hud">'+top.brain.score+'</b> من <b class="hud">'+min+'</b>.'):'بانتظار أول دورة تحليل.';
 $('stFill').style.width=(top?top.brain.score:0)+'%';$('stMark').style.left=min+'%';$('stMin').textContent=min;
 var p=s.paper;
 $('equity').textContent=fmt(p.equity);$('balance').textContent=fmt(p.balance);$('realized').textContent=fmt(p.realizedPnl);$('unrealized').textContent=fmt(p.unrealizedPnl);
 $('openCount').textContent='صفقات مفتوحة: '+s.openPositions.length+' · الرسوم: '+fmt(p.feesPaid)+' USDT';
 if(top){
  $('engSub').innerHTML='قراءة كل محرك على أعلى عملة: <b class="hud">'+esc(base(top.symbol))+'</b>';
  var E=[['رادار الحيتان','صفقات كبيرة وتدفق شراء/بيع',top.whale.score],['محلل السيولة','دفتر الأوامر والعمق والجدران',top.liquidity.score],['كاشف التجميع','السعر والحجم والامتصاص',top.accumulation.score],['صياد التصفية','التمويل والفائدة المفتوحة',top.liquidation.score],['اقتناص الدخول',top.entry.valid?'اختراق/إعادة اختبار مؤكد':'لا اختراق مؤكد بعد',top.entry.valid?85:20],['العقل التكيفي','يدمج الأدلة ويختار القرار',top.brain.score]];
  $('engines').innerHTML=E.map(function(e,i){return '<div class="eng">'+ring(e[2],i===5?AMB:e[2]>=35?ACC:'#7fb3d6',e[0])+'<b>'+e[0]+'</b><span>'+e[1]+'</span></div>';}).join('');
 }
 $('targets').innerHTML=an.slice(0,8).map(function(a,i){
  var c=function(v){return tone(v,101);};
  return '<div class="tg'+(i===0?' top':'')+'"><div class="hd"><div><div class="sym hud">'+esc(base(a.symbol))+'</div><div class="px hud">'+fmt(a.price,8)+'</div></div><div class="sc hud" style="color:'+(a.brain.eligible?GRN:i===0?ACC:'#b6c6d6')+'">'+a.brain.score+'</div></div>'
  +bar('حيتان',a.whale.score,c(a.whale.score))+bar('سيولة',a.liquidity.score,c(a.liquidity.score))+bar('تجميع',a.accumulation.score,c(a.accumulation.score))+bar('تصفية',a.liquidation.score,c(a.liquidation.score))
  +'<div class="dec" style="color:'+(a.brain.eligible?GRN:AMB)+'">'+(a.brain.eligible?esc(a.entry.side):'انتظار')+'</div></div>';
 }).join('')||'<div class="empty" style="grid-column:1/-1">بانتظار التحليل التفصيلي...</div>';
 $('alerts').innerHTML=s.alerts.length?s.alerts.slice(0,10).map(function(a){return '<div class="alert"><b class="hud">'+esc(base(a.symbol))+'</b> · <span class="hud '+(a.side==='LONG'?'long':'short')+'">'+esc(a.side)+'</span> · <span class="hud">'+a.score+'/100</span><div class="small">السعر <span class="hud">'+fmt(a.price,8)+'</span> · '+tm(a.time)+'<br>'+esc(a.message)+'</div></div>';}).join(''):'<div class="empty">لا توجد إشارات مؤكدة حتى الآن</div>';
 $('positions').innerHTML=s.openPositions.map(function(q){return '<tr><td class="hud">'+esc(base(q.symbol))+'</td><td class="hud '+(q.side==='LONG'?'long':'short')+'">'+esc(q.side)+'</td><td class="hud">'+fmt(q.entry,8)+'</td><td class="hud">'+fmt(q.markPrice,8)+'</td><td class="hud">'+fmt(q.stop,8)+'</td><td class="hud">'+fmt(q.targets[q.targetHit],8)+'</td><td class="hud '+(q.unrealizedPnl>=0?'up':'down')+'">'+fmt(q.unrealizedPnl)+'</td></tr>';}).join('');
 $('posEmpty').style.display=s.openPositions.length?'none':'block';
 var cl=s.closedPositions.slice(0,20);
 $('closed').innerHTML=cl.map(function(q){return '<tr><td class="hud">'+esc(base(q.symbol))+'</td><td class="hud '+(q.side==='LONG'?'long':'short')+'">'+esc(q.side)+'</td><td class="hud">'+fmt(q.entry,8)+'</td><td class="hud">'+fmt(q.exit,8)+'</td><td>'+esc(q.closeReason)+'</td><td class="hud '+(q.netPnl>=0?'up':'down')+'">'+fmt(q.netPnl)+'</td></tr>';}).join('');
 $('clEmpty').style.display=cl.length?'none':'block';
}
async function load(){
 try{var r=await fetch('/api/state',{cache:'no-store'});render(await r.json());}
 catch(e){$('updated').textContent='تعذر الاتصال';}
}
function bk(){fetch('/api/backup',{cache:'no-store'}).then(function(r){return r.json();}).then(function(b){var e=$('bkStatus');if(!e)return;if(!b.enabled){e.textContent='النسخ الاحتياطي الدائم: غير مفعّل (البيانات تضيع عند كل نشر)';e.style.color=AMB;return;}if(b.lastError){e.textContent='النسخ الاحتياطي: خطأ - '+b.lastError;e.style.color='#ff7d8f';return;}e.textContent=b.lastOkAt?('النسخ الاحتياطي الدائم: مفعّل · آخر نسخة '+tm(b.lastOkAt)):'النسخ الاحتياطي الدائم: مفعّل · بانتظار أول نسخة';e.style.color=GRN;}).catch(function(){});}
load();setInterval(load,5000);bk();setInterval(bk,60000);
</script>
<script>
(function(){
 var box=document.getElementById('cfgForm');if(!box)return;
 function q(t){return String(t==null?'':t).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
 function msg(t,ok){var m=document.getElementById('cfgMsg');m.textContent=t;m.style.color=ok?'#19c784':'#ff657c';}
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

module.exports = { getJson, hostCooldown, BACKUP, backupNow, restoreFromGithub, buildSnapshot, parseKlines, parseTradeRows, parseBook, parseOpenInterest, openPaperPosition, closePaperPosition, markToMarket, managePaperPositions, state, CONFIG };
