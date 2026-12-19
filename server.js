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
  fs.appendFile(CONFIG.logFile, line, () => {});
  if (++logWrites % 200 === 0) {            // cheap size check; keep one rotated copy
    fs.stat(CONFIG.logFile, (e, st) => {
      if (!e && st.size > CONFIG.logMaxBytes) fs.rename(CONFIG.logFile, CONFIG.logFile + '.old', () => {});
    });
  }
}

// ---- persistence: survives restarts only if the disk survives (Render free tier wipes it) ----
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

async function getJson(url, label = 'API') {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), CONFIG.requestTimeoutMs);
  try {
    const r = await fetch(url, {
      signal: controller.signal,
      headers: { 'Accept': 'application/json', 'User-Agent': 'CoinSniper-Paper/2.0' }
    });
    if (!r.ok) throw new Error(`${label}: HTTP ${r.status}`);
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
<title>قنّاص العملات V2</title>
<style>
:root{color-scheme:dark;--bg:#080d14;--panel:#111a25;--line:#263648;--muted:#91a3b7;--green:#19c784;--red:#ff657c;--blue:#63adff;--gold:#f4c76b}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:#edf4fb;font-family:system-ui,-apple-system,"Segoe UI",Tahoma,Arial}
header{padding:20px 16px;background:linear-gradient(120deg,#122338,#09111b);border-bottom:1px solid var(--line)}
.wrap{max-width:1350px;margin:auto;padding:0 14px}h1{margin:0;font-size:25px}.sub{color:var(--muted);font-size:13px;margin-top:6px}
.tag{display:inline-block;color:#62e8b2;border:1px solid #176b50;background:#0d2a22;border-radius:30px;padding:5px 10px;font-size:11px;margin-top:11px}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:11px;margin:15px 0}.card,.panel{background:var(--panel);border:1px solid var(--line);border-radius:13px;padding:13px}
.k{color:var(--muted);font-size:12px}.v{font-size:22px;font-weight:750;margin-top:5px}.panel{margin:13px 0}.panel h2{font-size:16px;margin:0 0 11px}
.exchanges{display:grid;grid-template-columns:repeat(4,1fr);gap:8px}.ex{background:#0b131d;border:1px solid var(--line);border-radius:9px;padding:10px;font-size:13px}
.dot{display:inline-block;width:8px;height:8px;border-radius:50%;background:#66788b;margin-left:6px}.online .dot{background:var(--green)}.offline .dot{background:var(--red)}
.engines{display:grid;grid-template-columns:repeat(3,1fr);gap:9px}.engine{padding:11px;background:#0b131d;border:1px solid var(--line);border-radius:9px}.engine b{font-size:13px}.engine p{margin:5px 0 0;color:var(--muted);font-size:11px;line-height:1.5}
.tablewrap{overflow:auto}table{width:100%;border-collapse:collapse;min-width:780px}th,td{padding:10px 8px;border-bottom:1px solid var(--line);text-align:right;font-size:12px;white-space:nowrap}th{color:var(--muted)}
.up{color:var(--green)}.down{color:var(--red)}.muted,.small{color:var(--muted)}.small{font-size:11px;line-height:1.6}.score{padding:4px 7px;border-radius:7px;background:#203142}.alert{padding:10px;border:1px solid var(--line);border-radius:9px;background:#0b131d;margin:7px 0}
.pill{font-size:10px;border-radius:20px;padding:3px 7px;background:#1d3345}.long{color:var(--green)}.short{color:var(--red)}.empty{padding:15px;text-align:center;color:var(--muted)}
.two{display:grid;grid-template-columns:1fr 1fr;gap:12px}.foot{padding:12px 2px 28px;color:var(--muted);font-size:11px;line-height:1.7}
@media(max-width:760px){.grid{grid-template-columns:repeat(2,1fr)}.exchanges{grid-template-columns:repeat(2,1fr)}.engines{grid-template-columns:repeat(2,1fr)}.two{grid-template-columns:1fr}h1{font-size:21px}.v{font-size:19px}}
</style></head><body>
<header><div class="wrap"><h1>🎯 قنّاص العملات <span style="color:#63adff">COIN SNIPER V2</span></h1>
<div class="sub">ستة محركات تحليلية · عقود آجلة · أربع منصات · عقل تكيفي</div><span class="tag">PAPER ONLY — لا توجد أوامر تداول حقيقية</span></div></header>
<main class="wrap">
<div class="grid">
<div class="card"><div class="k">العملات المراقبة</div><div class="v" id="marketsN">—</div></div>
<div class="card"><div class="k">إشارات المحاكاة</div><div class="v" id="signalsN">—</div></div>
<div class="card"><div class="k">المنصات المتصلة</div><div class="v" id="onlineN">—</div></div>
<div class="card"><div class="k">آخر تحديث</div><div class="v" style="font-size:14px" id="updated">جارٍ الاتصال</div></div>
</div>
<section class="panel"><h2>حالة المنصات</h2><div class="exchanges" id="exchanges"></div></section>
<section class="panel"><h2>المحركات الستة</h2><div class="engines" id="engines"></div></section>
<section class="panel"><h2>أفضل فرص الرصد</h2><div class="small">النتيجة تقييم للأدلة المتاحة وليست احتمال ربح. بيانات التفاصيل تُجمع لأعلى العملات حجماً فقط لتقليل ضغط واجهات المنصات.</div>
<div class="tablewrap"><table><thead><tr><th>العملة</th><th>السعر</th><th>درجة العقل</th><th>الحيتان</th><th>السيولة</th><th>التجميع</th><th>التصفية/OI</th><th>قرار الدخول</th></tr></thead><tbody id="analysis"><tr><td colspan="8" class="empty">بانتظار بيانات تفصيلية...</td></tr></tbody></table></div></section>
<div class="two"><section class="panel"><h2>تنبيهات القنّاص</h2><div id="alerts"><div class="empty">لا توجد إشارات بعد.</div></div></section>
<section class="panel"><h2>المحفظة الافتراضية</h2><div class="grid" style="grid-template-columns:repeat(2,1fr);margin:0">
<div><div class="k">الرصيد</div><div class="v" id="balance">—</div></div><div><div class="k">قيمة الحساب</div><div class="v" id="equity">—</div></div>
<div><div class="k">ربح/خسارة محققة</div><div class="v" id="realized">—</div></div><div><div class="k">ربح/خسارة عائمة</div><div class="v" id="unrealized">—</div></div></div>
<div class="small" id="openCount">الصفقات المفتوحة: —</div></section></div>
<section class="panel"><h2>الصفقات الافتراضية المفتوحة</h2><div class="tablewrap"><table><thead><tr><th>العملة</th><th>الاتجاه</th><th>الدخول</th><th>السعر</th><th>الستوب</th><th>الهدف التالي</th><th>عائم</th></tr></thead><tbody id="positions"><tr><td colspan="7" class="empty">لا توجد صفقات مفتوحة</td></tr></tbody></table></div></section>
<section class="panel"><h2>سجل الصفقات المغلقة</h2><div class="tablewrap"><table><thead><tr><th>العملة</th><th>الاتجاه</th><th>الدخول</th><th>الخروج</th><th>السبب</th><th>صافي النتيجة</th></tr></thead><tbody id="closed"><tr><td colspan="6" class="empty">لا توجد صفقات مغلقة</td></tr></tbody></table></div></section>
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
<section class="panel"><h2>الإعدادات والسجلات</h2><div class="small">للمراجعة: حمّل الملفات وأرسلها لي. على الخطة المجانية تُمسح الملفات عند إعادة التشغيل، فحمّلها بانتظام.</div><div style="margin-top:10px;display:flex;gap:8px;flex-wrap:wrap"><a class="pill" style="padding:8px 12px;color:#63adff" href="/api/export">⬇ تصدير الحالة الكاملة</a><a class="pill" style="padding:8px 12px;color:#63adff" href="/api/log">⬇ سجل الأحداث</a><a class="pill" style="padding:8px 12px;color:#63adff" href="/api/settings" target="_blank">⚙ الإعدادات</a><a class="pill" style="padding:8px 12px;color:#63adff" href="/api/outcomes" target="_blank">📊 نتائج الفرص</a></div></section>
<div class="foot">تنبيه تقني: هذه منظومة تجريبية تعتمد واجهات REST العامة وقد تتأخر أو تُرفض بعض الطلبات بسبب حدود المنصات. رادار الحيتان يرصد صفقات كبيرة نسبياً ولا يكشف هوية المتداول. محرك التصفية يستخدم التمويل والفائدة المفتوحة كسياق؛ لا يدّعي امتلاك تدفق تصفيات موحد. نتائج Paper Trading تقريبية ولا تثبت ربحية مستقبلية.</div>
</main>
<script>
const $=id=>document.getElementById(id);
const fmt=(x,d=2)=>Number(x||0).toLocaleString('en-US',{maximumFractionDigits:d});
const tm=x=>x?new Date(x).toLocaleTimeString('ar-SA'):'—';
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
async function load(){
 try{
 const r=await fetch('/api/state',{cache:'no-store'});const s=await r.json();
 $('marketsN').textContent=s.markets.length;$('signalsN').textContent=s.signals.length;
 const on=Object.values(s.exchangeStatus).filter(x=>x.online).length;$('onlineN').textContent=on+'/4';
 $('updated').textContent=tm(s.lastUpdate);
 $('exchanges').innerHTML=['Binance','Bybit','OKX','Bitget'].map(k=>{const x=s.exchangeStatus[k]||{};return '<div class="ex '+(x.online?'online':'offline')+'"><span class="dot"></span><b>'+k+'</b><div class="small">'+(x.online?'متصل · '+x.instruments+' عقد':'غير متصل')+'</div><div class="small">'+esc(x.error||'')+'</div></div>'}).join('');
 const names={whaleRadar:['رادار الحيتان','صفقات كبيرة وتدفق شراء/بيع'],liquidity:['محلل السيولة','دفتر الأوامر والعمق والجدران'],accumulation:['كاشف التجميع','السعر والحجم والامتصاص'],liquidation:['صياد التصفية','التمويل والفائدة المفتوحة'],sniperEntry:['اقتناص الدخول','اختراق وإعادة اختبار وATR'],adaptiveBrain:['العقل التكيفي','تقييم الأدلة واختيار القرار']};
 $('engines').innerHTML=Object.entries(names).map(([k,v])=>'<div class="engine"><b>'+v[0]+'</b><p>'+v[1]+' · '+(s.engineHealth[k]?.active?'نشط':'بانتظار البيانات')+'</p></div>').join('');
 $('analysis').innerHTML=(s.analyses||[]).slice(0,30).map(a=>'<tr><td><b>'+esc(a.symbol)+'</b></td><td>'+fmt(a.price,8)+'</td><td><span class="score">'+a.brain.score+'/100</span></td><td>'+a.whale.score+'</td><td>'+a.liquidity.score+'</td><td>'+a.accumulation.score+'</td><td>'+a.liquidation.score+'</td><td class="'+(a.brain.eligible?'up':'muted')+'">'+(a.brain.eligible?a.entry.side:'انتظار')+'</td></tr>').join('')||'<tr><td colspan="8" class="empty">بانتظار التحليل التفصيلي</td></tr>';
 $('alerts').innerHTML=s.alerts.length?s.alerts.slice(0,15).map(a=>'<div class="alert"><b>'+esc(a.symbol)+'</b> · <span class="'+(a.side==='LONG'?'long':'short')+'">'+a.side+'</span> · '+a.score+'/100<div class="small">السعر '+fmt(a.price,8)+' · '+tm(a.time)+'<br>'+esc(a.message)+'</div></div>').join(''):'<div class="empty">لا توجد إشارات مؤكدة حتى الآن.</div>';
 $('balance').textContent=fmt(s.paper.balance)+' USDT';$('equity').textContent=fmt(s.paper.equity)+' USDT';
 $('realized').textContent=fmt(s.paper.realizedPnl)+' USDT';$('unrealized').textContent=fmt(s.paper.unrealizedPnl)+' USDT';
 $('openCount').textContent='الصفقات المفتوحة: '+s.openPositions.length+' · الرسوم: '+fmt(s.paper.feesPaid)+' USDT';
 $('positions').innerHTML=s.openPositions.map(p=>'<tr><td>'+esc(p.symbol)+'</td><td class="'+(p.side==='LONG'?'long':'short')+'">'+p.side+'</td><td>'+fmt(p.entry,8)+'</td><td>'+fmt(p.markPrice,8)+'</td><td>'+fmt(p.stop,8)+'</td><td>'+fmt(p.targets[p.targetHit],8)+'</td><td>'+fmt(p.unrealizedPnl)+' USDT</td></tr>').join('')||'<tr><td colspan="7" class="empty">لا توجد صفقات مفتوحة</td></tr>';
 $('closed').innerHTML=s.closedPositions.slice(0,20).map(p=>'<tr><td>'+esc(p.symbol)+'</td><td>'+p.side+'</td><td>'+fmt(p.entry,8)+'</td><td>'+fmt(p.exit,8)+'</td><td>'+esc(p.closeReason)+'</td><td class="'+(p.netPnl>=0?'up':'down')+'">'+fmt(p.netPnl)+' USDT</td></tr>').join('')||'<tr><td colspan="6" class="empty">لا توجد صفقات مغلقة</td></tr>';
 }catch(e){$('updated').textContent='تعذر الاتصال بالخادم';}
}
load();setInterval(load,5000);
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
  if(req.method==='GET'&&url.pathname==='/api/state'){
    return sendJson(res,200,{
      mode:state.mode,startedAt:state.startedAt,lastUpdate:state.lastUpdate,updating:state.updating,
      exchangeStatus:state.exchangeStatus,markets:state.markets,signals:state.signals,
      alerts:state.alerts,analyses:state.analyses||[],openPositions:state.openPositions,
      closedPositions:state.closedPositions,engineHealth:state.engineHealth,
      paper:state.paper,settings:state.settings,errors:state.errors.slice(0,20)
    });
  }
  if(req.method==='GET'&&url.pathname==='/api/settings') return sendJson(res,200,settingsView());
  if(req.method==='GET'&&url.pathname==='/api/export'){
    const body=JSON.stringify(exportView(),null,2);
    res.writeHead(200,{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','Content-Disposition':`attachment; filename="coin-sniper-export-${new Date().toISOString().slice(0,16).replace(/[:T]/g,'-')}.json"`});
    return res.end(body);
  }
  if(req.method==='GET'&&url.pathname==='/api/log'){
    const lim=clamp(Number(url.searchParams.get('limit'))||2000,1,20000);
    let txt=''; try{ txt=fs.readFileSync(CONFIG.logFile,'utf8'); }catch(e){}
    const lines=txt.split('\n').filter(Boolean).slice(-lim).join('\n')+'\n';
    res.writeHead(200,{'Content-Type':'text/plain; charset=utf-8','Cache-Control':'no-store','Content-Disposition':'attachment; filename="coin-sniper-log.jsonl"'});
    return res.end(lines);
  }
  if(req.method==='GET'&&url.pathname==='/api/outcomes') return sendJson(res,200,{summary:outcomeSummary(),recent:outcomes.slice(0,50),pending:pendingOutcomes});
  if(req.method==='GET'&&url.pathname==='/health') return sendJson(res,200,{ok:true,mode:'PAPER_ONLY',lastUpdate:state.lastUpdate});
  if(req.method==='GET'&&(url.pathname==='/'||url.pathname==='/index.html')){
    res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store'});return res.end(html);
  }
  return sendJson(res,404,{error:'Not found'});
});

if (require.main === module) server.listen(CONFIG.port,()=>{
  console.log(`COIN SNIPER V2 running on http://localhost:${CONFIG.port}`);
  console.log('PAPER ONLY: no API keys, no private endpoints, no real order functions.');
  loadSettings();
  loadState();
  logLine({ type:'start', version:'2.1', config:{ minScore:CONFIG.paper.minScore, nearMissScore:CONFIG.nearMissScore } });
  (async function loop(){ await refresh(); setTimeout(loop, CONFIG.refreshMs); })();
});

process.on('unhandledRejection',e=>console.error('Unhandled rejection:',e));
process.on('uncaughtException',e=>console.error('Uncaught exception:',e));

module.exports = { parseKlines, parseTradeRows, parseBook, parseOpenInterest, openPaperPosition, closePaperPosition, markToMarket, managePaperPositions, state, CONFIG };
