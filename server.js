// GROK QUANT DESK — 24/7 Cloud Engine v4.1 (Node.js)
// نسخة مصحّحة بدون خطأ Syntax في السطر 291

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

const discoveredMap = new Map();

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
    const res = await fetch("https://api.binance.com/api/v3/ticker/24hr");
    if (!res.ok) throw new Error("Ticker 24hr status " + res.status);
    const list = await res.json();
    if (!Array.isArray(list)) return;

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

    state.lastMarketScanAt = new Date().toISOString();
  } catch (err) {
    console.error("Market scan failed:", err.message);
  }
}

async function scanWhaleFlow(symbol) {
  ensureSymbolStructures(symbol);
  const isDiscovered = discoveredMap.has(symbol);
  try {
    const tradesUrl = "https://api.binance.com/api/v3/trades?symbol=" + encodeURIComponent(symbol) + "&limit=80";
    const depthUrl = "https://api.binance.com/api/v3/depth?symbol=" + encodeURIComponent(symbol) + "&limit=20";
    const [tradesRes, depthRes] = await Promise.all([fetch(tradesUrl), fetch(depthUrl)]);

    if (!tradesRes.ok || !depthRes.ok) {
      throw new Error("Binance API status error");
    }

    const trades = await tradesRes.json();
    const depth = await depthRes.json();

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
    for (const [p, q] of (depth.bids || [])) bidWallUsd += parseFloat(p) * parseFloat(q);
    for (const [p, q] of (depth.asks || [])) askWallUsd += parseFloat(p) * parseFloat(q);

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
      label: whaleScore >= 25 ? "🐋 سيولة شرائية (محاكاة)" : whaleScore <= -25 ? "🐋 سيولة بيعية (محاكاة)" : "سيولة متوازنة",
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
    origin: p.origin || "WHALE+QUANT
