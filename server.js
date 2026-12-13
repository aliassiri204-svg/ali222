// GROK QUANT DESK — 24/7 Cloud Engine v4.3 (Node.js)
// نسخة كاملة ومستقرة: مسح العملات السريع + تركيز الحوت + عرض الصفقات + معالجة آمنة للاتصال

const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = process.env.PORT || 3000;
const STATE_FILE = path.join(__dirname, "state.json");

const CORE_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "AVAXUSDT", "XRPUSDT", "DOGEUSDT", "SUIUSDT"];
const MAX_DISCOVERED_SYMBOLS = 10;
const DISCOVERED_TTL_MS = 20 * 60 * 1000;
const WHALE_FOCUS_TTL_MS = 10 * 60 * 1000;

const BASE_PRICES = {
  BTCUSDT: 92450,
  ETHUSDT: 3320,
  SOLUSDT: 214,
  AVAXUSDT: 42.5,
  XRPUSDT: 2.45,
  DOGEUSDT: 0.41,
  SUIUSDT: 4.25
};

const BINANCE_BASES = [
  "https://data-api.binance.vision",
  "https://api.binance.com",
  "https://api1.binance.com",
  "https://api2.binance.com",
  "https://api3.binance.com"
];

const discoveredMap = new Map();
let lastGoodTickers = [];
let lastGoodTickerAt = 0;
let lastFallbackErrMsg = "";
let lastFallbackErrAt = 0;

function fetchWithTimeout(url, timeoutMs = 1500) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  return fetch(url, {
    signal: controller.signal,
    headers: {
      "Accept": "application/json",
      "User-Agent": "Mozilla/5.0"
    }
  }).finally(() => clearTimeout(timer));
}

async function fetchJsonWithFallback(endpointPath, timeoutMs = 1500) {
  let lastError = null;
  for (const base of BINANCE_BASES) {
    const url = `${base}${endpointPath}`;
    try {
      const res = await fetchWithTimeout(url, timeoutMs);
      if (!res.ok) {
        lastError = `${endpointPath} status ${res.status} on ${base}`;
        continue;
      }
      lastFallbackErrMsg = "";
      return await res.json();
    } catch (err) {
      lastError = `${endpointPath} error on ${base}: ${err && err.message ? err.message : err}`;
    }
  }
  const now = Date.now();
  if (lastError && (lastError !== lastFallbackErrMsg || now - lastFallbackErrAt > 5 * 60 * 1000)) {
    lastFallbackErrMsg = lastError;
    lastFallbackErrAt = now;
    console.warn("Fallback unavailable:", lastError);
  }
  return null;
}

function getActiveSymbols() {
  const now = Date.now();
  for (const [sym, info] of discoveredMap.entries()) {
    if (now - info.lastSeenAt > DISCOVERED_TTL_MS && !state.positions.some(p => p.symbol === sym)) {
      discoveredMap.delete(sym);
    }
  }
  const set = new Set([...CORE_SYMBOLS, ...discoveredMap.keys()]);
  if (state.focusedWhale && state.focusedWhale.symbol) {
    set.add(state.focusedWhale.symbol);
  }
  return [...set];
}

function ensureSymbolStructures(symbol, approxPrice = null) {
  if (!state.prices[symbol] || state.prices[symbol] <= 0) {
    state.prices[symbol] = BASE_PRICES[symbol] || (approxPrice && approxPrice > 0 ? approxPrice : 1);
  }
  if (!Array.isArray(state.ticks[symbol])) {
    const base = state.prices[symbol];
    const now = Date.now();
    state.ticks[symbol] = [];
    for (let i = 20; i >= 0; i--) {
      state.ticks[symbol].push({ p: base, t: now - i * 1000 });
    }
  }
  if (!(symbol in state.whaleSignals)) {
    state.whaleSignals[symbol] = null;
  }
}

let state = {
  balance: 100.0,
  initialBalance: 100.0,
  botRunning: true,
  mode: "whale_focus",
  activeSymbol: "BTCUSDT",
  focusedWhale: null,
  prices: { ...BASE_PRICES },
  ticks: Object.fromEntries(CORE_SYMBOLS.map(s => [s, []])),
  whaleSignals: Object.fromEntries(CORE_SYMBOLS.map(s => [s, null])),
  whaleAlerts: [],
  positions: [],
  logs: [],
  tradeHistory: [],
  wins: 0,
  totalClosed: 0,
  params: { sizePct: 20, conf: 62, sl: 0.8, tp: 1.6 },
  lastTradeAt: 0,
  liveFeedConnected: false,
  lastMarketScanAt: null,
  startedAt: new Date().toISOString()
};

function addLog(agent, msg) {
  const time = new Date().toISOString();
  state.logs.unshift({ agent, msg, time });
  if (state.logs.length > 90) state.logs.pop();
  console.log("[" + time + "] [" + agent + "] " + msg);
}

function getValidFocus() {
  if (!state.focusedWhale || !state.focusedWhale.symbol) return null;
  if (Date.now() > state.focusedWhale.expiresAt && !state.positions.some(p => p.symbol === state.focusedWhale.symbol)) {
    state.focusedWhale = null;
    return null;
  }
  return state.focusedWhale;
}

function setWhaleFocus(symbol, side, score, reason, manual = false) {
  ensureSymbolStructures(symbol);
  const now = Date.now();
  const prev = getValidFocus();
  const isDiscovered = discoveredMap.has(symbol);

  if (!manual && prev && prev.manual && prev.symbol !== symbol && Math.abs(score) < Math.abs(prev.score) + 20) {
    return;
  }
  if (!manual && prev && !prev.manual && prev.symbol !== symbol && Math.abs(score) <= Math.abs(prev.score)) {
    return;
  }

  const changed = !prev || prev.symbol !== symbol || prev.side !== side;
  state.focusedWhale = {
    symbol,
    side,
    score,
    reason,
    isDiscovered,
    manual,
    setAt: new Date(now).toISOString(),
    expiresAt: now + WHALE_FOCUS_TTL_MS
  };
  state.activeSymbol = symbol;

  if (changed) {
    addLog("FOCUS", "🎯 تركيز " + (manual ? "يدوي" : "تلقائي") + " على " + symbol + " (" + (side === "LONG" ? "شراء LONG" : "بيع SHORT") + ") — " + reason);
    saveState();
  }
}

function loadState() {
  try {
    if (fs.existsSync(STATE_FILE)) {
      const saved = JSON.parse(fs.readFileSync(STATE_FILE, "utf8"));
      state = {
        ...state,
        ...saved,
        prices: { ...BASE_PRICES, ...(saved.prices || {}) },
        ticks: saved.ticks && typeof saved.ticks === "object" ? saved.ticks : state.ticks,
        whaleSignals: saved.whaleSignals && typeof saved.whaleSignals === "object" ? saved.whaleSignals : state.whaleSignals,
        whaleAlerts: Array.isArray(saved.whaleAlerts) ? saved.whaleAlerts : [],
        tradeHistory: Array.isArray(saved.tradeHistory) ? saved.tradeHistory : []
      };
      for (const sym of CORE_SYMBOLS) ensureSymbolStructures(sym);
      for (const sym of Object.keys(state.prices || {})) ensureSymbolStructures(sym);
      addLog("SYSTEM", "تمت استعادة الحالة ورادار الحيتان بنجاح");
    }
  } catch (err) {
    console.error("Failed to load state:", err.message);
  }
}

function saveState() {
  try {
    const activeSet = new Set(getActiveSymbols());
    const trimmedTicks = {};
    for (const sym of activeSet) {
      if (Array.isArray(state.ticks[sym])) {
        trimmedTicks[sym] = state.ticks[sym].slice(-40);
      }
    }
    const snapshot = {
      balance: state.balance,
      initialBalance: state.initialBalance,
      botRunning: state.botRunning,
      mode: state.mode,
      activeSymbol: state.activeSymbol,
      focusedWhale: getValidFocus(),
      prices: state.prices,
      ticks: trimmedTicks,
      whaleSignals: state.whaleSignals,
      whaleAlerts: state.whaleAlerts.slice(0, 30),
      positions: state.positions,
      logs: state.logs.slice(0, 70),
      tradeHistory: state.tradeHistory.slice(0, 300),
      wins: state.wins,
      totalClosed: state.totalClosed,
      params: state.params,
      updatedAt: new Date().toISOString()
    };
    fs.writeFileSync(STATE_FILE, JSON.stringify(snapshot, null, 2), "utf8");
  } catch (err) {
    console.error("Failed to save state:", err.message);
  }
}

function computeSummaryStats() {
  const closed = state.tradeHistory || [];
  const winsList = closed.filter(t => Number(t.pnl) > 0);
  const lossesList = closed.filter(t => Number(t.pnl) < 0);
  const netPnl = +(closed.reduce((acc, t) => acc + Number(t.pnl || 0), 0)).toFixed(2);
  const avgWin = winsList.length
    ? +(winsList.reduce((acc, t) => acc + Number(t.pnl || 0), 0) / winsList.length).toFixed(2)
    : 0;
  const avgLoss = lossesList.length
    ? +(lossesList.reduce((acc, t) => acc + Number(t.pnl || 0), 0) / lossesList.length).toFixed(2)
    : 0;

  const bySymbol = new Map();
  for (const t of closed) {
    if (!t.symbol) continue;
    bySymbol.set(t.symbol, (bySymbol.get(t.symbol) || 0) + Number(t.pnl || 0));
  }
  let bestSymbol = null;
  let bestSymbolPnl = -Infinity;
  for (const [sym, pnl] of bySymbol.entries()) {
    if (pnl > bestSymbolPnl) {
      bestSymbolPnl = pnl;
      bestSymbol = sym;
    }
  }

  return {
    totalClosed: state.totalClosed,
    wins: state.wins,
    winRate: state.totalClosed ? Math.round((state.wins / state.totalClosed) * 100) : 0,
    netPnl,
    avgWin,
    avgLoss,
    bestSymbol: bestSymbol ? { symbol: bestSymbol, pnl: +bestSymbolPnl.toFixed(2) } : null,
    discoveredCount: discoveredMap.size,
    totalTradesLogged: closed.length
  };
}

async function scanMarketForWhales() {
  try {
    const fresh = await fetchJsonWithFallback("/api/v3/ticker/24hr", 1500);
    let list = null;

    if (Array.isArray(fresh) && fresh.length > 0) {
      list = fresh;
      lastGoodTickers = fresh;
      lastGoodTickerAt = Date.now();
    } else if (lastGoodTickers.length > 0 && Date.now() - lastGoodTickerAt < 10 * 60 * 1000) {
      list = lastGoodTickers;
    }

    state.lastMarketScanAt = new Date().toISOString();
    if (!Array.isArray(list) || list.length === 0) {
      return;
    }

    const coreSet = new Set(CORE_SYMBOLS);
    const ignoredStable = new Set(["USDCUSDT", "FDUSDUSDT", "TUSDUSDT", "BUSDUSDT", "USDPUSDT", "EURUSDT"]);
    const candidates = [];

    for (const item of list) {
      const sym = item.symbol;
      if (!sym || !sym.endsWith("USDT") || coreSet.has(sym) || ignoredStable.has(sym)) continue;
      if (sym.endsWith("UPUSDT") || sym.endsWith("DOWNUSDT") || sym.endsWith("BULLUSDT") || sym.endsWith("BEARUSDT")) continue;

      const quoteVol = parseFloat(item.quoteVolume || "0");
      const rawChangePct = parseFloat(item.priceChangePercent || "0");
      const priceChangePct = Math.abs(rawChangePct);
      const lastPrice = parseFloat(item.lastPrice || "0");
      const count = parseInt(item.count || "0", 10);

      if (lastPrice > 0 && quoteVol >= 1000000 && (priceChangePct >= 1.8 || count >= 15000)) {
        const score = (priceChangePct * 1.4 + Math.log10(Math.max(count, 10))) * Math.log10(Math.max(quoteVol, 10));
        candidates.push({ sym, quoteVol, rawChangePct, priceChangePct, lastPrice, count, score });
      }
    }

    candidates.sort((a, b) => b.score - a.score);
    const topNew = candidates.slice(0, MAX_DISCOVERED_SYMBOLS);
    const now = Date.now();
    const newSymbolsSet = new Set(topNew.map(c => c.sym));

    for (const [sym, info] of discoveredMap.entries()) {
      const match = list.find(x => x.symbol === sym);
      if (match) {
        const qVol = parseFloat(match.quoteVolume || "0");
        const chg = Math.abs(parseFloat(match.priceChangePercent || "0"));
        if (qVol >= 800000 && chg >= 1.2) {
          info.lastSeenAt = now;
          info.quoteVolume24h = Math.round(qVol);
          info.priceChangePct24h = +chg.toFixed(2);
        }
      }
    }

    for (const c of topNew) {
      const volText = c.quoteVol >= 1e6 ? "$" + (c.quoteVol / 1e6).toFixed(1) + "M" : "$" + Math.round(c.quoteVol / 1e3) + "K";
      const signText = c.rawChangePct >= 0 ? "+" + c.rawChangePct.toFixed(1) + "%" : c.rawChangePct.toFixed(1) + "%";
      if (!discoveredMap.has(c.sym) && discoveredMap.size < MAX_DISCOVERED_SYMBOLS) {
        discoveredMap.set(c.sym, {
          addedAt: now,
          lastSeenAt: now,
          reason: "حركة " + signText + " | سيولة 24س " + volText,
          quoteVolume24h: Math.round(c.quoteVol),
          priceChangePct24h: +c.rawChangePct.toFixed(2)
        });
        ensureSymbolStructures(c.sym, c.lastPrice);
        state.prices[c.sym] = c.lastPrice;
        addLog("SCANNER", "🔎 اكتشاف عملة جديدة: " + c.sym + " (" + signText + " | سيولة " + volText + ")");
      } else if (discoveredMap.has(c.sym)) {
        const info = discoveredMap.get(c.sym);
        info.lastSeenAt = now;
        info.reason = "حركة " + signText + " | سيولة 24س " + volText;
        info.quoteVolume24h = Math.round(c.quoteVol);
        info.priceChangePct24h = +c.rawChangePct.toFixed(2);
      }
    }

    for (const sym of [...discoveredMap.keys()]) {
      if (!newSymbolsSet.has(sym) && discoveredMap.size > MAX_DISCOVERED_SYMBOLS) {
        const info = discoveredMap.get(sym);
        if (now - info.lastSeenAt > 3 * 60 * 1000 && !state.positions.some(p => p.symbol === sym)) {
          discoveredMap.delete(sym);
        }
      }
    }
  } catch (err) {
    state.lastMarketScanAt = new Date().toISOString();
    console.error("Market scan failed:", err.message);
  }
}

async function scanWhaleFlow(symbol) {
  ensureSymbolStructures(symbol);
  const isDiscovered = discoveredMap.has(symbol);
  try {
    const tradesPath = "/api/v3/trades?symbol=" + encodeURIComponent(symbol) + "&limit=80";
    const depthPath = "/api/v3/depth?symbol=" + encodeURIComponent(symbol) + "&limit=20";
    const [trades, depth] = await Promise.all([
      fetchJsonWithFallback(tradesPath, 1500),
      fetchJsonWithFallback(depthPath, 1500)
    ]);

    let buyVolUsd = 0;
    let sellVolUsd = 0;
    const tradeValues = [];

    for (const t of (Array.isArray(trades) ? trades : [])) {
      const price = parseFloat(t.price);
      const qty = parseFloat(t.qty);
      const usd = price * qty;
      tradeValues.push({ usd, isBuyerMaker: Boolean(t.isBuyerMaker), price });
      if (!t.isBuyerMaker) buyVolUsd += usd;
      else sellVolUsd += usd;
    }

    const WHALE_MULTIPLIER = 5;
    const MIN_WHALE_USD = isDiscovered ? 2500 : 4500;
    const sorted = [...tradeValues].map(x => x.usd).sort((a, b) => a - b);
    const medianUsd = sorted[Math.floor(sorted.length / 2)] || 100;
    const whaleThreshold = Math.max(medianUsd * WHALE_MULTIPLIER, MIN_WHALE_USD);

    let whaleBuyUsd = 0;
    let whaleSellUsd = 0;
    let whaleCount = 0;
    let largestUsd = 0;

    for (const tv of tradeValues) {
      if (tv.usd >= whaleThreshold) {
        whaleCount++;
        if (tv.usd > largestUsd) largestUsd = tv.usd;
        if (!tv.isBuyerMaker) whaleBuyUsd += tv.usd;
        else whaleSellUsd += tv.usd;
      }
    }

    let bidWallUsd = 0;
    let askWallUsd = 0;
    for (const [p, q] of ((depth && depth.bids) || [])) bidWallUsd += parseFloat(p) * parseFloat(q);
    for (const [p, q] of ((depth && depth.asks) || [])) askWallUsd += parseFloat(p) * parseFloat(q);

    const totalFlow = buyVolUsd + sellVolUsd;
    const flowRatio = totalFlow > 0 ? (buyVolUsd - sellVolUsd) / totalFlow : 0;
    const totalBook = bidWallUsd + askWallUsd;
    const bookImbalance = totalBook > 0 ? (bidWallUsd - askWallUsd) / totalBook : 0;

    const netWhaleUsd = whaleBuyUsd - whaleSellUsd;
    const whaleBias = (whaleBuyUsd + whaleSellUsd) > 0
      ? netWhaleUsd / (whaleBuyUsd + whaleSellUsd)
      : flowRatio;

    const whaleScore = Math.max(-100, Math.min(100, Math.round((flowRatio * 45) + (whaleBias * 35) + (bookImbalance * 20))));

    let label = "سيولة متوازنة";
    if (whaleScore >= 24) label = isDiscovered ? "🆕🐋 دخول حيتان شراء" : "🐋 دخول حيتان شراء";
    else if (whaleScore <= -24) label = isDiscovered ? "🆕🐋 تصريف حيتان بيع" : "🐋 تصريف حيتان بيع";
    else if (isDiscovered) label = "🆕 مراقبة عملة مكتشفة";

    const sig = {
      symbol,
      isDiscovered,
      whaleScore,
      label,
      buyVolUsd: Math.round(buyVolUsd),
      sellVolUsd: Math.round(sellVolUsd),
      whaleCount,
      largestUsd: Math.round(largestUsd),
      bidPct: Math.round(((bidWallUsd / Math.max(totalBook, 1)) * 100)),
      askPct: Math.round(((askWallUsd / Math.max(totalBook, 1)) * 100)),
      updatedAt: new Date().toISOString()
    };

    if (Math.abs(whaleScore) >= 28 && whaleCount >= 2) {
      const focusSide = whaleScore > 0 ? "LONG" : "SHORT";
      const reason = (whaleScore > 0 ? "ضخ شراء حيتان" : "تصريف بيع حيتان") + " (قوة " + whaleScore + " • أكبر صفقة $" + sig.largestUsd.toLocaleString() + ")";
      setWhaleFocus(symbol, focusSide, whaleScore, reason, false);
    }

    const ALERT_SCORE_MIN = 30;
    const ALERT_MIN_WHALES = 2;
    const COOLDOWN_MS = 20000;

    if (Math.abs(whaleScore) >= ALERT_SCORE_MIN && whaleCount >= ALERT_MIN_WHALES) {
      const lastAlert = state.whaleAlerts[0];
      const tooSoon = lastAlert && lastAlert.symbol === symbol && (Date.now() - new Date(lastAlert.time).getTime() < COOLDOWN_MS);
      if (!tooSoon) {
        const alertObj = {
          symbol,
          isDiscovered,
          side: whaleScore > 0 ? "BUY" : "SELL",
          score: whaleScore,
          largestUsd: sig.largestUsd,
          count: whaleCount,
          time: new Date().toISOString()
        };
        state.whaleAlerts.unshift(alertObj);
        if (state.whaleAlerts.length > 30) state.whaleAlerts.pop();
        addLog("WHALE", (isDiscovered ? "[جديدة] " : "") + (whaleScore > 0 ? "🐋 ضخ شراء" : "🐋 ضغط بيع") + " على " + symbol + " | قوة: " + whaleScore + " | أكبر صفقة: $" + sig.largestUsd.toLocaleString());
      }
    }

    state.whaleSignals[symbol] = sig;
    return sig;
  } catch (e) {
    const prev = state.whaleSignals[symbol];
    const drift = Math.round((Math.random() - 0.48) * 30);
    const whaleScore = Math.max(-85, Math.min(85, (prev ? Math.round(prev.whaleScore * 0.6) : 0) + drift));
    const bidPct = Math.max(25, Math.min(75, 50 + Math.round(whaleScore * 0.25)));
    const sig = {
      symbol,
      isDiscovered,
      whaleScore,
      label: whaleScore >= 25 ? "🐋 سيولة شرائية" : whaleScore <= -25 ? "🐋 سيولة بيعية" : "سيولة متوازنة",
      buyVolUsd: 42000 + Math.max(0, whaleScore * 400),
      sellVolUsd: 42000 + Math.max(0, -whaleScore * 400),
      whaleCount: Math.abs(whaleScore) >= 25 ? 2 : 0,
      largestUsd: Math.abs(whaleScore) >= 25 ? 18500 : 3200,
      bidPct,
      askPct: 100 - bidPct,
      updatedAt: new Date().toISOString()
    };
    state.whaleSignals[symbol] = sig;
    return sig;
  }
}

function computeQuantMetrics(symbol) {
  ensureSymbolStructures(symbol);
  const arr = state.ticks[symbol] || [];
  const whale = state.whaleSignals[symbol] || { whaleScore: 0, label: "متوازن", bidPct: 50, askPct: 50, whaleCount: 0, largestUsd: 0 };
  const focus = getValidFocus();
  const isFocused = focus && focus.symbol === symbol;

  if (arr.length < 5) {
    return { momentum30s: 0, skew: 0, upVar: 0, dnVar: 0, whaleScore: whale.whaleScore, whale, side: "HOLD", confidence: 50, isFocused };
  }

  const now = arr[arr.length - 1].t;
  const currentPrice = arr[arr.length - 1].p;

  let pastPrice = arr[0].p;
  for (let i = arr.length - 1; i >= 0; i--) {
    if (now - arr[i].t >= 30000) {
      pastPrice = arr[i].p;
      break;
    }
  }

  const momentum30s = ((currentPrice - pastPrice) / Math.max(pastPrice, 1e-8)) * 100;

  const recent = arr.slice(-30);
  let upVar = 0;
  let dnVar = 0;
  for (let i = 1; i < recent.length; i++) {
    const ret = ((recent[i].p - recent[i - 1].p) / Math.max(recent[i - 1].p, 1e-8)) * 100;
    if (ret > 0) upVar += ret * ret;
    else if (ret < 0) dnVar += ret * ret;
  }

  const denom = upVar + dnVar;
  const skew = denom > 1e-12 ? (upVar - dnVar) / denom : 0;

  const MOM_MIN = isFocused ? 0.008 : 0.015;
  const SKEW_MIN = isFocused ? 0.06 : 0.11;
  const WHALE_SCORE_MIN = isFocused ? 10 : 14;

  let side = "HOLD";
  if (momentum30s > MOM_MIN && skew > SKEW_MIN && whale.whaleScore >= WHALE_SCORE_MIN) {
    side = "LONG";
  } else if (momentum30s < -MOM_MIN && skew < -SKEW_MIN && whale.whaleScore <= -WHALE_SCORE_MIN) {
    side = "SHORT";
  }

  if (isFocused && side !== "HOLD" && side !== focus.side) {
    side = "HOLD";
  }

  const alignBonus = (momentum30s > 0 && skew > 0 && whale.whaleScore > 0) || (momentum30s < 0 && skew < 0 && whale.whaleScore < 0) ? 16 : 0;
  const whaleBonus = Math.min(18, Math.round(Math.abs(whale.whaleScore) * 0.25));
  const focusBonus = isFocused ? 8 : 0;
  const rawConf = 48 + alignBonus + whaleBonus + focusBonus + Math.min(14, Math.abs(skew) * 18) + Math.min(10, Math.abs(momentum30s) * 80);
  const confidence = Math.max(50, Math.min(98, Math.round(rawConf)));

  return { momentum30s, skew, upVar, dnVar, whaleScore: whale.whaleScore, whale, side, confidence, isFocused };
}

function openPosition(symbol, side, origin = "WHALE-QUANT") {
  const maxPos = state.mode === "focus" ? 1 : 3;
  if (state.positions.length >= maxPos) return false;
  if (state.positions.some(p => p.symbol === symbol)) return false;

  const margin = +(state.balance * (state.params.sizePct / 100)).toFixed(2);
  if (margin < 1) return false;

  const entry = state.prices[symbol];
  if (!entry || entry <= 0) return false;

  const sl = side === "LONG" ? entry * (1 - state.params.sl / 100) : entry * (1 + state.params.sl / 100);
  const tp = side === "LONG" ? entry * (1 + state.params.tp / 100) : entry * (1 - state.params.tp / 100);

  state.positions.push({
    id: Date.now() + "-" + Math.random().toString(36).slice(2, 6),
    symbol,
    side,
    origin,
    isDiscovered: discoveredMap.has(symbol),
    entry,
    margin,
    sl,
    tp,
    openedAt: new Date().toISOString()
  });

  state.lastTradeAt = Date.now();
  addLog("EXEC", "دخول " + (side === "LONG" ? "شراء LONG" : "بيع SHORT") + " (" + origin + ") على " + symbol + " بحجم $" + margin + " عند $" + entry);
  saveState();
  return true;
}

function closePosition(id, reason = "إغلاق") {
  const idx = state.positions.findIndex(p => p.id === id);
  if (idx === -1) return;

  const p = state.positions[idx];
  const cur = state.prices[p.symbol] || p.entry;
  const pct = p.side === "LONG" ? (cur - p.entry) / p.entry : (p.entry - cur) / p.entry;
  const pnl = +(p.margin * pct).toFixed(2);

  state.balance = Math.max(0, +(state.balance + pnl).toFixed(2));
  state.totalClosed += 1;
  if (pnl > 0) state.wins += 1;
  state.positions.splice(idx, 1);

  state.tradeHistory.unshift({
    id: p.id,
    symbol: p.symbol,
    side: p.side,
    origin: p.origin || "WHALE+QUANT",
    isDiscovered: Boolean(p.isDiscovered),
    entry: p.entry,
    exit: cur,
    margin: p.margin,
    pnl,
    pct: +((pct * 100).toFixed(2)),
    reason,
    balanceAfter: state.balance,
    openedAt: p.openedAt || "",
    closedAt: new Date().toISOString()
  });
  if (state.tradeHistory.length > 300) state.tradeHistory.pop();

  addLog("CLOSER", "إغلاق " + (p.side === "LONG" ? "شراء LONG" : "بيع SHORT") + " (" + reason + ") " + p.symbol + " | صافي: " + (pnl >= 0 ? "+" : "") + "$" + pnl + " | الرصيد: $" + state.balance);
  saveState();
}

function checkPositions() {
  for (const p of [...state.positions]) {
    const cur = state.prices[p.symbol];
    if (!cur) continue;
    if (p.side === "LONG") {
      if (cur >= p.tp) closePosition(p.id, "هدف TP");
      else if (cur <= p.sl) closePosition(p.id, "وقف SL");
    } else {
      if (cur <= p.tp) closePosition(p.id, "هدف TP");
      else if (cur >= p.sl) closePosition(p.id, "وقف SL");
    }
  }
}

function pushTick(symbol, price) {
  if (!price || isNaN(price) || price <= 0) return;
  ensureSymbolStructures(symbol, price);
  state.prices[symbol] = price;
  state.ticks[symbol].push({ p: price, t: Date.now() });
  if (state.ticks[symbol].length > 90) state.ticks[symbol].shift();
  checkPositions();
}

async function pollPricesAndTrade() {
  const activeSymbols = getActiveSymbols();
  try {
    const list = await fetchJsonWithFallback("/api/v3/ticker/price", 1500);
    if (Array.isArray(list) && list.length > 0) {
      const map = new Map(list.map(x => [x.symbol, parseFloat(x.price)]));
      for (const sym of activeSymbols) {
        if (map.has(sym)) pushTick(sym, map.get(sym));
      }
      state.liveFeedConnected = true;
    } else {
      throw new Error("Invalid price list");
    }
  } catch (e) {
    state.liveFeedConnected = false;
    for (const sym of activeSymbols) {
      const prev = state.prices[sym] || BASE_PRICES[sym] || 1;
      const shock = (Math.random() - 0.494) * 0.0024;
      const dec = prev >= 1000 ? 2 : (prev < 1 ? 4 : 3);
      const next = +(prev * (1 + shock)).toFixed(dec);
      pushTick(sym, next);
    }
  }

  if (state.botRunning && Date.now() - state.lastTradeAt > 4500) {
    const focus = getValidFocus();
    let pool = activeSymbols;

    if (state.mode === "focus" && focus) {
      pool = [focus.symbol];
    } else if (focus) {
      pool = [focus.symbol, ...activeSymbols.filter(s => s !== focus.symbol)];
    }

    for (const sym of pool) {
      const q = computeQuantMetrics(sym);
      if ((q.side === "LONG" || q.side === "SHORT") && q.confidence >= state.params.conf) {
        const origin = focus && focus.symbol === sym
          ? "WHALE-FOCUS"
          : (discoveredMap.has(sym) ? "WHALE-NEW+QUANT" : "WHALE+QUANT");
        if (openPosition(sym, q.side, origin)) break;
      }
    }
  }
}

let whaleScanCursor = 0;
async function pollWhaleRadarCycle() {
  const activeSymbols = getActiveSymbols();
  if (!activeSymbols.length) return;
  const focus = getValidFocus();

  let sym;
  if (focus && whaleScanCursor % 2 === 0) {
    sym = focus.symbol;
  } else {
    sym = activeSymbols[whaleScanCursor % activeSymbols.length];
  }
  whaleScanCursor++;
  await scanWhaleFlow(sym);
}

function readJsonBody(req) {
  return new Promise((resolve) => {
    let raw = "";
    req.on("data", chunk => { raw += chunk; });
    req.on("end", () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        resolve({});
      }
    });
  });
}

const server = http.createServer(async (req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (req.method === "OPTIONS") {
    res.writeHead(204);
    return res.end();
  }

  const reqPath = (req.url || "/").split("?")[0];

  if (reqPath === "/api/trades.csv") {
    const headers = ["id,symbol,side,origin,isDiscovered,entry,exit,margin,pnl,pct,reason,balanceAfter,openedAt,closedAt"];
    const rows = state.tradeHistory.map(t =>
      [t.id, t.symbol, t.side, t.origin || "", t.isDiscovered ? "1" : "0", t.entry, t.exit, t.margin, t.pnl, t.pct, '"' + String(t.reason || "").replace(/"/g, '""') + '"', t.balanceAfter, '"' + (t.openedAt || "") + '"', '"' + (t.closedAt || "") + '"'].join(",")
    );
    res.writeHead(200, {
      "Content-Type": "text/csv; charset=utf-8",
      "Content-Disposition": "attachment; filename=whale-trades-log.csv"
    });
    return res.end("\uFEFF" + [headers, ...rows].join("\n"));
  }

  if (reqPath === "/health") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({
      ok: true,
      botRunning: state.botRunning,
      uptimeSec: Math.round(process.uptime()),
      activeSymbolsCount: getActiveSymbols().length,
      discoveredCount: discoveredMap.size,
      focusedWhale: getValidFocus()
    }));
  }

  if (reqPath === "/api/state" && req.method === "GET") {
    const activeSymbols = getActiveSymbols();
    const metrics = {};
    for (const sym of activeSymbols) metrics[sym] = computeQuantMetrics(sym);

    const discoveredList = [...discoveredMap.entries()].map(([symbol, info]) => ({
      symbol,
      ...info
    }));

    const livePositions = state.positions.map(p => {
      const cur = state.prices[p.symbol] || p.entry;
      const pct = p.side === "LONG" ? (cur - p.entry) / p.entry : (p.entry - cur) / p.entry;
      const unrealizedPnl = +(p.margin * pct).toFixed(2);
      return {
        ...p,
        currentPrice: cur,
        unrealizedPnl,
        unrealizedPct: +((pct * 100).toFixed(2))
      };
    });

    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({
      balance: state.balance,
      initialBalance: state.initialBalance,
      botRunning: state.botRunning,
      mode: state.mode,
      focusedWhale: getValidFocus(),
      liveFeedConnected: state.liveFeedConnected,
      lastMarketScanAt: state.lastMarketScanAt,
      activeSymbols,
      discoveredSymbols: discoveredList,
      summaryStats: computeSummaryStats(),
      prices: state.prices,
      metrics,
      whaleSignals: state.whaleSignals,
      whaleAlerts: state.whaleAlerts.slice(0, 15),
      positions: livePositions,
      wins: state.wins,
      totalClosed: state.totalClosed,
      params: state.params,
      logs: state.logs.slice(0, 35),
      tradeHistory: state.tradeHistory.slice(0, 120)
    }));
  }

  if (reqPath === "/api/focus" && req.method === "POST") {
    const body = await readJsonBody(req);
    if (body.clear) {
      state.focusedWhale = null;
      addLog("FOCUS", "تم إلغاء قفل التركيز والعودة للمسح التلقائي");
      saveState();
      res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
      return res.end(JSON.stringify({ ok: true, focusedWhale: null }));
    }
    const sym = String(body.symbol || "").trim().toUpperCase();
    const side = body.side === "SHORT" ? "SHORT" : "LONG";
    if (sym) {
      const sig = state.whaleSignals[sym];
      const score = sig ? sig.whaleScore : (side === "LONG" ? 40 : -40);
      setWhaleFocus(sym, side, score, "تركيز يدوي من لوحة التحكم", true);
    }
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({ ok: true, focusedWhale: getValidFocus() }));
  }

  if (reqPath === "/api/mode" && req.method === "POST") {
    state.mode = state.mode === "focus" ? "multi" : "focus";
    addLog("SYSTEM", state.mode === "focus" ? "وضع التركيز الحصري على عملة الحوت 🎯" : "وضع الأولوية مع مراقبة متعددة 🌐");
    saveState();
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({ ok: true, mode: state.mode }));
  }

  if (reqPath === "/api/toggle" && req.method === "POST") {
    state.botRunning = !state.botRunning;
    addLog("EXEC", state.botRunning ? "تم تشغيل البوت السحابي + رادار الحيتان ✅" : "تم إيقاف البوت السحابي ⏸️");
    saveState();
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({ botRunning: state.botRunning }));
  }

  if (reqPath === "/api/kill" && req.method === "POST") {
    state.botRunning = false;
    [...state.positions].forEach(p => closePosition(p.id, "إيقاف طارئ"));
    addLog("CLOSER", "🛑 تم تفعيل الإيقاف الطارئ عن بُعد");
    saveState();
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({ ok: true }));
  }

  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
  res.end(`<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>GROK WHALE RADAR 24/7</title>
  <style>
    :root {
      --bg: #050811;
      --panel: rgba(13, 20, 38, 0.90);
      --panel-2: rgba(19, 29, 54, 0.94);
      --border: rgba(56, 189, 248, 0.22);
      --text: #f8fafc;
      --muted: #94a3b8;
      --cyan: #22d3ee;
      --violet: #a78bfa;
      --buy: #10b981;
      --sell: #fb7185;
      --amber: #fbbf24;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Tahoma, sans-serif;
      background:
        radial-gradient(circle at 15% 8%, rgba(34, 211, 238, 0.14), transparent 36%),
        radial-gradient(circle at 85% 12%, rgba(167, 139, 250, 0.14), transparent 38%),
        var(--bg);
      color: var(--text);
      padding: 14px;
    }
    .wrap { max-width: 1020px; margin: 0 auto; }
    .hero {
      background: linear-gradient(135deg, rgba(15, 23, 42, 0.96), rgba(11, 27, 46, 0.92));
      border: 1px solid var(--border);
      border-radius: 20px;
      padding: 16px;
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      margin-bottom: 12px;
      box-shadow: 0 18px 40px rgba(0, 0, 0, 0.42);
    }
    .brand { display: flex; align-items: center; gap: 12px; }
    .logo {
      width: 44px; height: 44px; border-radius: 14px;
      display: grid; place-items: center; font-size: 22px;
      background: linear-gradient(135deg, rgba(34,211,238,0.22), rgba(167,139,250,0.22));
      border: 1px solid rgba(34,211,238,0.35);
    }
    .title { font-size: 17px; font-weight: 800; }
    .sub { font-size: 12px; color: var(--muted); margin-top: 2px; }
    .actions { display: flex; flex-wrap: wrap; gap: 8px; }
    .btn {
      border: none; border-radius: 11px; padding: 8px 13px;
      font-weight: 800; font-size: 12px; cursor: pointer; text-decoration: none; display: inline-flex; align-items: center; gap: 5px;
    }
    .btn-green { background: var(--buy); color: #03150e; }
    .btn-red { background: var(--sell); color: #fff; }
    .btn-cyan { background: rgba(34,211,238,0.16); color: var(--cyan); border: 1px solid rgba(34,211,238,0.35); }

    .grid-4 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
      gap: 10px;
      margin-bottom: 12px;
    }
    .stat {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: 13px;
    }
    .stat-label { font-size: 11px; color: var(--muted); }
    .stat-val { font-size: 20px; font-weight: 900; margin-top: 5px; }
    .stat-hint { font-size: 11px; color: var(--cyan); margin-top: 3px; }

    .grid-2 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(310px, 1fr));
      gap: 12px;
      margin-bottom: 12px;
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 18px;
      padding: 15px;
      margin-bottom: 12px;
    }
    .card-head {
      display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 12px; flex-wrap: wrap;
    }
    .card-title { font-size: 15px; font-weight: 800; }

    .focus-box {
      background: linear-gradient(135deg, rgba(34,211,238,0.12), rgba(167,139,250,0.10));
      border: 1px solid rgba(34,211,238,0.35);
      border-radius: 15px;
      padding: 13px;
      margin-bottom: 12px;
    }
    .focus-top { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; }
    .coin-badge { font-size: 16px; font-weight: 900; color: var(--cyan); }
    .tag-new {
      font-size: 10px; font-weight: 800; padding: 2px 7px; border-radius: 7px;
      background: rgba(251, 191, 36, 0.16); color: var(--amber);
      border: 1px solid rgba(251, 191, 36, 0.35);
    }
    .side-pill {
      display: inline-block; padding: 3px 9px; border-radius: 8px;
      font-size: 11px; font-weight: 800;
    }
    .side-buy { background: rgba(16, 185, 129, 0.16); color: var(--buy); border: 1px solid rgba(16,185,129,0.35); }
    .side-sell { background: rgba(251, 113, 133, 0.16); color: var(--sell); border: 1px solid rgba(251,113,133,0.35); }

    .whale-item {
      background: var(--panel-2);
      border: 1px solid rgba(148, 163, 184, 0.14);
      border-radius: 13px;
      padding: 11px 12px;
      margin-bottom: 9px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
    }
    .whale-item:last-child { margin-bottom: 0; }
    .btn-sm {
      border: 1px solid rgba(34,211,238,0.35);
      background: rgba(34,211,238,0.12);
      color: var(--cyan);
      padding: 6px 10px;
      border-radius: 9px;
      font-size: 11px;
      font-weight: 800;
      cursor: pointer;
      white-space: nowrap;
    }
    .btn-sm.active { background: var(--cyan); color: #041018; }

    .trade-card {
      background: var(--panel-2);
      border: 1px solid rgba(148, 163, 184, 0.14);
      border-radius: 14px;
      padding: 11px 13px;
      margin-bottom: 9px;
      display: grid;
      grid-template-columns: 1fr auto;
      gap: 10px;
      align-items: center;
    }
    .trade-card:last-child { margin-bottom: 0; }
    .prices-row { font-size: 11px; color: var(--muted); margin-top: 5px; line-height: 1.5; }
    .prices-row b { color: var(--text); }
    .pnl-box { text-align: left; }
    .pnl-val { font-size: 15px; font-weight: 900; }
    .pos { color: var(--buy); }
    .neg { color: var(--sell); }
    .log-item { padding: 7px 0; border-bottom: 1px solid rgba(148,163,184,0.12); font-size: 12px; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="hero">
      <div class="brand">
        <div class="logo">🐋</div>
        <div>
          <div class="title">GROK WHALE RADAR 24/7</div>
          <div id="statusTxt" class="sub">جاري الاتصال بالمحرك السحابي...</div>
          <div id="scanTxt" class="sub">مسح السوق للعملات الجديدة: جاري الفحص...</div>
        </div>
      </div>
      <div class="actions">
        <button id="modeBtn" class="btn btn-cyan" onclick="toggleMode()">وضع التركيز</button>
        <a class="btn btn-cyan" href="/api/trades.csv" target="_blank">CSV</a>
        <button class="btn btn-green" onclick="toggleBot()">تشغيل/إيقاف</button>
        <button class="btn btn-red" onclick="killAll()">طوارئ</button>
      </div>
    </div>

    <div class="grid-4">
      <div class="stat">
        <div class="stat-label">الرصيد الحالي</div>
        <div id="bal" class="stat-val">$100.00</div>
        <div id="netPnl" class="stat-hint">صافي الأداء: $0.00</div>
      </div>
      <div class="stat">
        <div class="stat-label">العملة المركّز عليها الآن</div>
        <div id="focusedCoin" class="stat-val" style="color:var(--cyan);">تلقائي</div>
        <div id="focusedReason" class="stat-hint">بانتظار دخول حوت قوي</div>
      </div>
      <div class="stat">
        <div class="stat-label">العملات المكتشفة</div>
        <div id="discCount" class="stat-val" style="color:var(--amber);">0 عملة</div>
        <div class="stat-hint">خارج القائمة الأساسية</div>
      </div>
      <div class="stat">
        <div class="stat-label">الصفقات / نسبة الفوز</div>
        <div id="st" class="stat-val">0 | 0%</div>
        <div id="bestSym" class="stat-hint">أفضل عملة: —</div>
      </div>
    </div>

    <div class="grid-2">
      <div class="card">
        <div class="card-head">
          <div class="card-title">🎯 التركيز على عملة الحوت والعملات المكتشفة</div>
          <button class="btn-sm" onclick="clearFocus()">مسح التركيز</button>
        </div>

        <div id="focusBox" class="focus-box">
          <div class="focus-top">
            <span class="coin-badge">رادار الحيتان في وضع المسح النشط</span>
            <span class="tag-new">تلقائي</span>
          </div>
          <div class="sub" style="margin-top:6px;">عند رصد ضخ شراء أو تصريف بيع من حوت، سيركّز البوت تلقائياً على تلك العملة ويتداول في اتجاهها.</div>
        </div>

        <div id="discoveredBox" class="sub">جاري البحث عن عملات نشطة خارج القائمة الأساسية...</div>
      </div>

      <div class="card">
        <div class="card-head">
          <div class="card-title">📊 الصفقات النشطة والمغلقة</div>
          <span class="sub">شراء LONG / بيع SHORT</span>
        </div>
        <div id="tradesBox" class="sub">لا توجد صفقات مسجلة بعد...</div>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <div class="card-title">🐋 رادار تدفق السيولة والحيتان (الأساسية + المكتشفة)</div>
        <span class="sub">اضغط "تركيز هنا" لتوجيه البوت نحو أي عملة</span>
      </div>
      <div id="whales"></div>
    </div>

    <div class="card">
      <div class="card-head">
        <div class="card-title">سجل العمليات الفوري</div>
      </div>
      <div id="logs"></div>
    </div>
  </div>

  <script>
    function fmtPrice(v) {
      const n = Number(v || 0);
      if (n >= 1000) return "$" + n.toFixed(2);
      if (n >= 1) return "$" + n.toFixed(3);
      return "$" + n.toFixed(5);
    }

    async function refresh() {
      const statusEl = document.getElementById("statusTxt");
      try {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), 25000);
        const r = await fetch("/api/state", { cache: "no-store", signal: controller.signal });
        clearTimeout(timer);
        if (!r.ok) {
          throw new Error("HTTP " + r.status);
        }
        const d = await r.json();

        // تحديث فوري لحالة الاتصال والرصيد قبل رسم باقي الأقسام
        const feedTag = d.liveFeedConnected ? " • اتصال مباشر" : " • وضع احتياطي";
        if (statusEl) {
          statusEl.textContent = (d.botRunning ? "البوت + رادار الحيتان يعمل 24/7" : "البوت متوقف مؤقتاً") + feedTag;
        }
        const balEl = document.getElementById("bal");
        if (balEl) balEl.textContent = "$" + Number(d.balance || 0).toFixed(2);
        const modeBtnEl = document.getElementById("modeBtn");
        if (modeBtnEl) modeBtnEl.textContent = d.mode === "focus" ? "الوضع: تركيز حصري 🎯" : "الوضع: أولوية الحوت 🌐";

        try {
          const s = d.summaryStats || {};
          const net = Number(s.netPnl || 0);
          const netEl = document.getElementById("netPnl");
          if (netEl) {
            netEl.textContent = "صافي الأداء: " + (net >= 0 ? "+" : "") + "$" + net.toFixed(2);
            netEl.className = "stat-hint " + (net >= 0 ? "pos" : "neg");
          }
          const wr = typeof s.winRate === "number" ? s.winRate : 0;
          const stEl = document.getElementById("st");
          if (stEl) stEl.textContent = (d.totalClosed || 0) + " | " + wr + "%";
          const bestEl = document.getElementById("bestSym");
          if (bestEl) {
            bestEl.textContent = s.bestSymbol ? ("أفضل عملة: " + s.bestSymbol.symbol + " (" + (s.bestSymbol.pnl >= 0 ? "+" : "") + "$" + s.bestSymbol.pnl + ")") : "أفضل عملة: —";
          }
        } catch (_) {}

        try {
          const disc = Array.isArray(d.discoveredSymbols) ? d.discoveredSymbols : [];
          const discCountEl = document.getElementById("discCount");
          if (discCountEl) discCountEl.textContent = disc.length + " عملة";
          const scanEl = document.getElementById("scanTxt");
          if (scanEl) {
            const activeCount = Array.isArray(d.activeSymbols) ? d.activeSymbols.length : 0;
            const scanTime = d.lastMarketScanAt ? " • آخر مسح: " + String(d.lastMarketScanAt).slice(11, 19) + " UTC" : "";
            scanEl.textContent = "الأزواج المراقبة حالياً: " + activeCount + scanTime;
          }

          const f = d.focusedWhale;
          const focusedCoinEl = document.getElementById("focusedCoin");
          const focusedReasonEl = document.getElementById("focusedReason");
          const focusBoxEl = document.getElementById("focusBox");
          if (f && f.symbol) {
            if (focusedCoinEl) focusedCoinEl.textContent = f.symbol;
            if (focusedReasonEl) focusedReasonEl.textContent = (f.side === "LONG" ? "تركيز شراء LONG" : "تركيز بيع SHORT") + " • قوة " + f.score;
            if (focusBoxEl) {
              focusBoxEl.innerHTML =
                "<div class=\"focus-top\">" +
                  "<div><span class=\"coin-badge\">" + f.symbol + "</span> " + (f.isDiscovered ? "<span class=\"tag-new\">عملة مكتشفة</span>" : "") + "</div>" +
                  "<span class=\"side-pill " + (f.side === "LONG" ? "side-buy" : "side-sell") + "\">" + (f.side === "LONG" ? "شراء LONG" : "بيع SHORT") + "</span>" +
                "</div>" +
                "<div class=\"sub\" style=\"margin-top:6px;\">" + (f.reason || "") + "</div>";
            }
          } else {
            if (focusedCoinEl) focusedCoinEl.textContent = "تلقائي";
            if (focusedReasonEl) focusedReasonEl.textContent = "بانتظار دخول حوت قوي";
            if (focusBoxEl) {
              focusBoxEl.innerHTML =
                "<div class=\"focus-top\"><span class=\"coin-badge\">رادار الحيتان في وضع المسح النشط</span><span class=\"tag-new\">تلقائي</span></div>" +
                "<div class=\"sub\" style=\"margin-top:6px;\">عند رصد ضخ شراء أو تصريف بيع من حوت، سيركّز البوت تلقائياً على تلك العملة ويتداول في اتجاهها.</div>";
            }
          }

          const discBoxEl = document.getElementById("discoveredBox");
          if (discBoxEl) {
            discBoxEl.innerHTML = disc.length
              ? disc.map(x => {
                  const sideArg = (x.priceChangePct24h || 0) >= 0 ? "LONG" : "SHORT";
                  const activeCls = f && f.symbol === x.symbol ? "active" : "";
                  const btnTxt = f && f.symbol === x.symbol ? "مُركّز عليها" : "تركيز هنا";
                  return "<div class=\"whale-item\">" +
                    "<div><div><b>" + x.symbol + "</b> <span class=\"tag-new\">مكتشفة</span></div><div class=\"sub\">" + (x.reason || "") + "</div></div>" +
                    "<button class=\"btn-sm " + activeCls + "\" onclick=\"focusCoin('" + x.symbol + "', '" + sideArg + "')\">" + btnTxt + "</button>" +
                  "</div>";
                }).join("")
              : "<div class=\"sub\">جاري مسح السوق لالتقاط العملات النشطة خارج القائمة...</div>";
          }
        } catch (_) {}

        try {
          const openCards = (Array.isArray(d.positions) ? d.positions : []).map(p => {
            const pnl = Number(p.unrealizedPnl || 0);
            return "<div class=\"trade-card\">" +
              "<div>" +
                "<div><b>" + p.symbol + "</b> <span class=\"side-pill " + (p.side === "LONG" ? "side-buy" : "side-sell") + "\">" + (p.side === "LONG" ? "شراء LONG" : "بيع SHORT") + "</span> " + (p.isDiscovered ? "<span class=\"tag-new\">مكتشفة</span>" : "") + "</div>" +
                "<div class=\"prices-row\">دخول: <b>" + fmtPrice(p.entry) + "</b> • الحالي: <b>" + fmtPrice(p.currentPrice) + "</b> • هدف: <b>" + fmtPrice(p.tp) + "</b></div>" +
              "</div>" +
              "<div class=\"pnl-box\"><div class=\"pnl-val " + (pnl >= 0 ? "pos" : "neg") + "\">" + (pnl >= 0 ? "+" : "") + "$" + pnl.toFixed(2) + "</div><div class=\"sub\">نشطة الآن</div></div>" +
            "</div>";
          });

          const closedCards = (Array.isArray(d.tradeHistory) ? d.tradeHistory : []).slice(0, 6).map(t => {
            const pnl = Number(t.pnl || 0);
            return "<div class=\"trade-card\">" +
              "<div>" +
                "<div><b>" + t.symbol + "</b> <span class=\"side-pill " + (t.side === "LONG" ? "side-buy" : "side-sell") + "\">" + (t.side === "LONG" ? "شراء LONG" : "بيع SHORT") + "</span> " + (t.isDiscovered ? "<span class=\"tag-new\">مكتشفة</span>" : "") + "</div>" +
                "<div class=\"prices-row\">دخول: <b>" + fmtPrice(t.entry) + "</b> • خروج: <b>" + fmtPrice(t.exit) + "</b> • هامش: <b>$" + Number(t.margin || 0).toFixed(2) + "</b></div>" +
              "</div>" +
              "<div class=\"pnl-box\"><div class=\"pnl-val " + (pnl >= 0 ? "pos" : "neg") + "\">" + (pnl >= 0 ? "+" : "") + "$" + pnl.toFixed(2) + "</div><div class=\"sub\">" + (t.reason || "") + "</div></div>" +
            "</div>";
          });

          const tradesBoxEl = document.getElementById("tradesBox");
          if (tradesBoxEl) {
            const allTrades = [...openCards, ...closedCards];
            tradesBoxEl.innerHTML = allTrades.length ? allTrades.join("") : "<div class=\"sub\">لا توجد صفقات مسجلة بعد...</div>";
          }
        } catch (_) {}

        try {
          const f = d.focusedWhale;
          const wList = Object.values(d.whaleSignals || {}).filter(Boolean).sort((a, b) => Math.abs(b.whaleScore) - Math.abs(a.whaleScore));
          const whalesEl = document.getElementById("whales");
          if (whalesEl) {
            whalesEl.innerHTML = wList.length
              ? wList.map(w => {
                  const sideGuess = w.whaleScore < 0 ? "SHORT" : "LONG";
                  const isCurFocus = f && f.symbol === w.symbol;
                  return "<div class=\"whale-item\">" +
                    "<div><div><b>" + w.symbol + "</b> " + (w.isDiscovered ? "<span class=\"tag-new\">مكتشفة</span>" : "") + " <span class=\"sub\">(" + fmtPrice((d.prices || {})[w.symbol]) + ")</span></div>" +
                    "<div class=\"sub\">" + w.label + " • قوة: <b>" + w.whaleScore + "</b> • BID " + w.bidPct + "%</div></div>" +
                    "<button class=\"btn-sm " + (isCurFocus ? "active" : "") + "\" onclick=\"focusCoin('" + w.symbol + "', '" + sideGuess + "')\">" + (isCurFocus ? "مُركّز عليها" : "تركيز هنا") + "</button>" +
                  "</div>";
                }).join("")
              : "<div class=\"sub\">جاري مسح السيولة...</div>";
          }

          const logsEl = document.getElementById("logs");
          if (logsEl) {
            logsEl.innerHTML = (Array.isArray(d.logs) ? d.logs : []).slice(0, 14).map(l =>
              "<div class=\"log-item\"><span style=\"color:var(--cyan);font-weight:700;\">[" + l.agent + "]</span> " + l.msg + "</div>"
            ).join("");
          }
        } catch (_) {}
      } catch (err) {
        if (statusEl) {
          statusEl.textContent = err.name === "AbortError"
            ? "استيقاظ السيرفر المجاني أو بطء الشبكة — جارٍ إعادة المحاولة..."
            : "تعذر تحديث البيانات (" + err.message + ") — جارٍ إعادة المحاولة...";
        }
      }
    }

    async function focusCoin(symbol, side) {
      await fetch("/api/focus", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ symbol, side }) });
      refresh();
    }
    async function clearFocus() {
      await fetch("/api/focus", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ clear: true }) });
      refresh();
    }
    async function toggleMode() { await fetch("/api/mode", { method: "POST" }); refresh(); }
    async function toggleBot() { await fetch("/api/toggle", { method: "POST" }); refresh(); }
    async function killAll() { await fetch("/api/kill", { method: "POST" }); refresh(); }

    refresh();
    setInterval(refresh, 2500);
  </script>
</body>
</html>`);
});

process.on("uncaughtException", (err) => {
  console.error("Uncaught Exception:", err.message);
});

process.on("unhandledRejection", (err) => {
  console.error("Unhandled Rejection:", err && err.message ? err.message : err);
});

loadState();
const now = Date.now();
for (const sym of getActiveSymbols()) {
  const base = state.prices[sym] || BASE_PRICES[sym] || 1;
  if (!state.ticks[sym] || !state.ticks[sym].length) {
    state.ticks[sym] = [];
    for (let i = 30; i >= 0; i--) {
      state.ticks[sym].push({
        p: +(base * (1 + (Math.random() - 0.5) * 0.003)).toFixed(base >= 1000 ? 2 : (base < 1 ? 4 : 3)),
        t: now - i * 1000
      });
    }
  }
}

scanMarketForWhales();
pollPricesAndTrade();
setInterval(scanMarketForWhales, 30000);
setInterval(pollPricesAndTrade, 2500);
setInterval(pollWhaleRadarCycle, 1500);
setInterval(saveState, 15000);

server.listen(PORT, () => {
  addLog("SWARM", "تم تشغيل محرك GROK WHALE CLOUD 24/7 (v4.3) على المنفذ " + PORT);
});

