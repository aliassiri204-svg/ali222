// GROK QUANT DESK — 24/7 Cloud Engine v3 (Node.js)
// يجمع بين: زخم 30 ثانية + التباين النصفي (Skew) + رادار الحيتان وتدفق السيولة الفعلي + مسح السوق للعملات الجديدة

const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = process.env.PORT || 3000;
const STATE_FILE = path.join(__dirname, "state.json");

const CORE_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "AVAXUSDT", "XRPUSDT", "DOGEUSDT", "SUIUSDT"];
const MAX_DISCOVERED_SYMBOLS = 8;
const DISCOVERED_TTL_MS = 15 * 60 * 1000; // 15 دقيقة ما لم يستمر النشاط

const BASE_PRICES = {
  BTCUSDT: 92450,
  ETHUSDT: 3320,
  SOLUSDT: 214,
  AVAXUSDT: 42.5,
  XRPUSDT: 2.45,
  DOGEUSDT: 0.41,
  SUIUSDT: 4.25
};

// discoveredMap: symbol -> { addedAt, lastSeenAt, reason, quoteVolume24h, priceChangePct24h }
const discoveredMap = new Map();

function getActiveSymbols() {
  const now = Date.now();
  for (const [sym, info] of discoveredMap.entries()) {
    if (now - info.lastSeenAt > DISCOVERED_TTL_MS && !state.positions.some(p => p.symbol === sym)) {
      discoveredMap.delete(sym);
    }
  }
  return [...CORE_SYMBOLS, ...discoveredMap.keys()];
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
  mode: "multi", // "focus" | "multi"
  activeSymbol: "BTCUSDT",
  prices: { ...BASE_PRICES },
  ticks: Object.fromEntries(CORE_SYMBOLS.map(s => [s, []])),
  whaleSignals: Object.fromEntries(CORE_SYMBOLS.map(s => [s, null])),
  whaleAlerts: [],
  positions: [],
  logs: [],
  tradeHistory: [],
  wins: 0,
  totalClosed: 0,
  params: { sizePct: 20, conf: 65, sl: 0.8, tp: 1.6 },
  lastTradeAt: 0,
  liveFeedConnected: false,
  lastMarketScanAt: null,
  startedAt: new Date().toISOString()
};

function addLog(agent, msg) {
  const time = new Date().toISOString();
  state.logs.unshift({ agent, msg, time });
  if (state.logs.length > 80) state.logs.pop();
  console.log(`[${time}] [${agent}] ${msg}`);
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
      prices: state.prices,
      ticks: trimmedTicks,
      whaleSignals: state.whaleSignals,
      whaleAlerts: state.whaleAlerts.slice(0, 30),
      positions: state.positions,
      logs: state.logs.slice(0, 60),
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
  const totalTrades = closed.length;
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
    totalTradesLogged: totalTrades
  };
}

// مسح شامل للسوق لاكتشاف العملات (USDT) التي تشهد نشاطاً أو حركة حيتان محتملة خارج القائمة الأساسية
async function scanMarketForWhales() {
  try {
    const res = await fetch("https://api.binance.com/api/v3/ticker/24hr");
    if (!res.ok) throw new Error("Ticker 24hr status " + res.status);
    const list = await res.json();
    if (!Array.isArray(list)) return;

    const coreSet = new Set(CORE_SYMBOLS);
    const candidates = [];

    for (const item of list) {
      const sym = item.symbol;
      if (!sym || !sym.endsWith("USDT") || coreSet.has(sym)) continue;
      // استبعاد عملات الهامش المرفوعة أو الرموز غير القياسية
      if (sym.endsWith("UPUSDT") || sym.endsWith("DOWNUSDT") || sym.endsWith("BULLUSDT") || sym.endsWith("BEARUSDT")) continue;

      const quoteVol = parseFloat(item.quoteVolume || "0");
      const priceChangePct = Math.abs(parseFloat(item.priceChangePercent || "0"));
      const lastPrice = parseFloat(item.lastPrice || "0");
      const count = parseInt(item.count || "0", 10);

      // نبحث عن عملات ذات سيولة معقولة (فوق 4 مليون دولار يومياً) وحركة نشطة أو قفزة في الصفقات/السعر
      if (lastPrice > 0 && quoteVol >= 4000000 && (priceChangePct >= 4.5 || count >= 50000)) {
        const score = priceChangePct * Math.log10(Math.max(quoteVol, 10));
        candidates.push({ sym, quoteVol, priceChangePct, lastPrice, score });
      }
    }

    candidates.sort((a, b) => b.score - a.score);
    const topNew = candidates.slice(0, MAX_DISCOVERED_SYMBOLS);
    const now = Date.now();
    const newSymbolsSet = new Set(topNew.map(c => c.sym));

    // تحديث العملات المكتشفة الحالية إذا لا تزال نشطة
    for (const [sym, info] of discoveredMap.entries()) {
      const match = list.find(x => x.symbol === sym);
      if (match) {
        const qVol = parseFloat(match.quoteVolume || "0");
        const chg = Math.abs(parseFloat(match.priceChangePercent || "0"));
        if (qVol >= 2500000 && chg >= 2.5) {
          info.lastSeenAt = now;
          info.quoteVolume24h = Math.round(qVol);
          info.priceChangePct24h = +chg.toFixed(2);
        }
      }
    }

    // إضافة عملات جديدة خارج القائمة الأساسية
    for (const c of topNew) {
      if (!discoveredMap.has(c.sym) && discoveredMap.size < MAX_DISCOVERED_SYMBOLS) {
        discoveredMap.set(c.sym, {
          addedAt: now,
          lastSeenAt: now,
          reason: `حركة ${c.priceChangePct.toFixed(1)}% | سيولة 24س $${Math.round(c.quoteVolume / 1e6)}M`,
          quoteVolume24h: Math.round(c.quoteVolume),
          priceChangePct24h: +c.priceChangePct.toFixed(2)
        });
        ensureSymbolStructures(c.sym, c.lastPrice);
        state.prices[c.sym] = c.lastPrice;
        addLog("SCANNER", `🔎 تم رصد عملة جديدة خارج القائمة: ${c.sym} (${c.priceChangePct.toFixed(1)}% | سيولة $${Math.round(c.quoteVolume / 1e6)}M)`);
      } else if (discoveredMap.has(c.sym)) {
        const info = discoveredMap.get(c.sym);
        info.lastSeenAt = now;
        info.quoteVolume24h = Math.round(c.quoteVolume);
        info.priceChangePct24h = +c.priceChangePct.toFixed(2);
      }
    }

    // إزالة العملات القديمة غير النشطة إذا امتلأ الحد الأقصى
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

// رادار الحيتان وتدفق السيولة (Whale & Liquidity Detector)
async function scanWhaleFlow(symbol) {
  ensureSymbolStructures(symbol);
  const isDiscovered = discoveredMap.has(symbol);
  try {
    const [tradesRes, depthRes] = await Promise.all([
      fetch(`https://api.binance.com/api/v3/trades?symbol=${symbol}&limit=80`),
      fetch(`https://api.binance.com/api/v3/depth?symbol=${symbol}&limit=20`)
    ]);

    if (!tradesRes.ok || !depthRes.ok) throw new Error("Binance API status error");

    const trades = await tradesRes.json();
    const depth = await depthRes.json();

    let buyVolUsd = 0;
    let sellVolUsd = 0;
    const tradeValues = [];

    for (const t of trades) {
      const price = parseFloat(t.price);
      const qty = parseFloat(t.qty);
      const usd = price * qty;
      tradeValues.push({ usd, isBuyerMaker: t.isBuyerMaker, price });
      if (!t.isBuyerMaker) buyVolUsd += usd;
      else sellVolUsd += usd;
    }

    const WHALE_MULTIPLIER = 6;
    const MIN_WHALE_USD = 5000;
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
    if (whaleScore >= 25) label = isDiscovered ? "🆕🐋 دخول حيتان شراء" : "🐋 دخول حيتان شراء";
    else if (whaleScore <= -25) label = isDiscovered ? "🆕🐋 تصريف حيتان بيع" : "🐋 تصريف حيتان بيع";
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

    const ALERT_SCORE_MIN = 35;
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
        addLog("WHALE", `${isDiscovered ? "[جديدة] " : ""}${whaleScore > 0 ? "🐋 ضخ شراء" : "🐋 ضغط بيع"} على ${symbol} | قوة: ${whaleScore} | أكبر صفقة: $${sig.largestUsd.toLocaleString()}`);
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

// دمج زخم 30 ثانية + التباين النصفي (Skew) + بصمة الحيتان (Whale Score)
function computeQuantMetrics(symbol) {
  ensureSymbolStructures(symbol);
  const arr = state.ticks[symbol] || [];
  const whale = state.whaleSignals[symbol] || { whaleScore: 0, label: "متوازن", bidPct: 50, askPct: 50, whaleCount: 0, largestUsd: 0 };

  if (arr.length < 5) {
    return { momentum30s: 0, skew: 0, upVar: 0, dnVar: 0, whaleScore: whale.whaleScore, whale, side: "HOLD", confidence: 50 };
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

  const MOM_MIN = 0.014;
  const SKEW_MIN = 0.10;
  const WHALE_SCORE_MIN = 12;

  let side = "HOLD";
  if (momentum30s > MOM_MIN && skew > SKEW_MIN && whale.whaleScore >= WHALE_SCORE_MIN) {
    side = "LONG";
  } else if (momentum30s < -MOM_MIN && skew < -SKEW_MIN && whale.whaleScore <= -WHALE_SCORE_MIN) {
    side = "SHORT";
  }

  const alignBonus = (momentum30s > 0 && skew > 0 && whale.whaleScore > 0) || (momentum30s < 0 && skew < 0 && whale.whaleScore < 0) ? 16 : 0;
  const whaleBonus = Math.min(18, Math.round(Math.abs(whale.whaleScore) * 0.25));
  const rawConf = 48 + alignBonus + whaleBonus + Math.min(14, Math.abs(skew) * 18) + Math.min(10, Math.abs(momentum30s) * 80);
  const confidence = Math.max(50, Math.min(97, Math.round(rawConf)));

  return { momentum30s, skew, upVar, dnVar, whaleScore: whale.whaleScore, whale, side, confidence };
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
    entry,
    margin,
    sl,
    tp,
    openedAt: new Date().toISOString()
  });

  state.lastTradeAt = Date.now();
  addLog("EXEC", `دخول ${side} (${origin}) على ${symbol} بحجم $${margin} عند $${entry}`);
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

  addLog("CLOSER", `إغلاق ${p.side} (${reason}) ${p.symbol} | صافي: ${pnl >= 0 ? "+" : ""}$${pnl} | الرصيد: $${state.balance}`);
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
    const res = await fetch("https://api.binance.com/api/v3/ticker/price");
    if (res.ok) {
      const list = await res.json();
      const map = new Map(list.map(x => [x.symbol, parseFloat(x.price)]));
      for (const sym of activeSymbols) {
        if (map.has(sym)) pushTick(sym, map.get(sym));
      }
      state.liveFeedConnected = true;
    } else {
      throw new Error("HTTP " + res.status);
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
    const pool = state.mode === "focus" ? [state.activeSymbol] : activeSymbols;
    for (const sym of pool) {
      const q = computeQuantMetrics(sym);
      if ((q.side === "LONG" || q.side === "SHORT") && q.confidence >= state.params.conf) {
        const origin = discoveredMap.has(sym) ? "WHALE-NEW+QUANT" : "WHALE+QUANT";
        if (openPosition(sym, q.side, origin)) break;
      }
    }
  }
}

let whaleScanCursor = 0;
async function pollWhaleRadarCycle() {
  const activeSymbols = getActiveSymbols();
  if (!activeSymbols.length) return;
  const sym = activeSymbols[whaleScanCursor % activeSymbols.length];
  whaleScanCursor++;
  await scanWhaleFlow(sym);
}

const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (req.method === "OPTIONS") {
    res.writeHead(204);
    return res.end();
  }

  if (req.url === "/api/trades.csv") {
    const headers = ["id,symbol,side,entry,exit,margin,pnl,pct,reason,balanceAfter,openedAt,closedAt"];
    const rows = state.tradeHistory.map(t =>
      [t.id, t.symbol, t.side, t.entry, t.exit, t.margin, t.pnl, t.pct, `"${String(t.reason || "").replace(/"/g, '""')}"`, t.balanceAfter, `"${t.openedAt || ""}"`, `"${t.closedAt || ""}"`].join(",")
    );
    res.writeHead(200, {
      "Content-Type": "text/csv; charset=utf-8",
      "Content-Disposition": "attachment; filename=whale-trades-log.csv"
    });
    return res.end("\uFEFF" + [headers, ...rows].join("\n"));
  }

  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({
      ok: true,
      botRunning: state.botRunning,
      uptimeSec: Math.round(process.uptime()),
      activeSymbolsCount: getActiveSymbols().length,
      discoveredCount: discoveredMap.size
    }));
  }

  if (req.url === "/api/state" && req.method === "GET") {
    const activeSymbols = getActiveSymbols();
    const metrics = {};
    for (const sym of activeSymbols) metrics[sym] = computeQuantMetrics(sym);

    const discoveredList = [...discoveredMap.entries()].map(([symbol, info]) => ({
      symbol,
      ...info
    }));

    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({
      balance: state.balance,
      initialBalance: state.initialBalance,
      botRunning: state.botRunning,
      mode: state.mode,
      liveFeedConnected: state.liveFeedConnected,
      lastMarketScanAt: state.lastMarketScanAt,
      activeSymbols,
      discoveredSymbols: discoveredList,
      summaryStats: computeSummaryStats(),
      prices: state.prices,
      metrics,
      whaleSignals: state.whaleSignals,
      whaleAlerts: state.whaleAlerts.slice(0, 15),
      positions: state.positions,
      wins: state.wins,
      totalClosed: state.totalClosed,
      params: state.params,
      logs: state.logs.slice(0, 30),
      tradeHistory: state.tradeHistory.slice(0, 120)
    }));
  }

  if (req.url === "/api/toggle" && req.method === "POST") {
    state.botRunning = !state.botRunning;
    addLog("EXEC", state.botRunning ? "تم تشغيل البوت السحابي + رادار الحيتان ✅" : "تم إيقاف البوت السحابي ⏸️");
    saveState();
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({ botRunning: state.botRunning }));
  }

  if (req.url === "/api/kill" && req.method === "POST") {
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
  <title>GROK WHALE CLOUD 24/7</title>
  <style>
    body { margin:0; font-family:-apple-system,sans-serif; background:#04070d; color:#f8fafc; padding:14px; }
    .card { background:#090f1d; border:1px solid rgba(34,211,238,.25); border-radius:14px; padding:12px; margin-bottom:10px; }
    .row { display:flex; justify-content:space-between; align-items:center; gap:8px; flex-wrap:wrap; }
    .btn { border:none; border-radius:10px; padding:8px 12px; font-weight:700; cursor:pointer; text-decoration:none; display:inline-block; }
    .green { background:#10b981; color:#04100a; }
    .red { background:#f43f5e; color:#fff; }
    .blue { background:#0284c7; color:#fff; font-size:12px; padding:6px 10px; }
    .cyan { color:#22d3ee; } .up { color:#10b981; } .down { color:#f43f5e; }
    .muted { color:#94a3b8; font-size:11px; }
    .item { padding:7px 0; border-bottom:1px solid rgba(148,163,184,.12); font-size:12px; }
    .badge { background:rgba(34,211,238,.15); color:#22d3ee; padding:2px 6px; border-radius:6px; font-size:10px; margin-right:4px; }
  </style>
</head>
<body>
  <div class="card row">
    <div>
      <strong>🐋 GROK WHALE CLOUD 24/7</strong>
      <div id="statusTxt" style="font-size:12px;color:#94a3b8;">جاري الاتصال...</div>
      <div id="scanTxt" class="muted">مسح السوق للعملات الجديدة: جاري الفحص...</div>
    </div>
    <div>
      <button class="btn green" onclick="toggleBot()">تشغيل/إيقاف</button>
      <button class="btn red" onclick="killAll()">طوارئ</button>
    </div>
  </div>

  <div class="card row">
    <div><span class="muted">الرصيد</span><div id="bal" style="font-size:20px;font-weight:800;">$0.00</div></div>
    <div><span class="muted">الصفقات / الفوز</span><div id="st" class="cyan" style="font-size:16px;font-weight:800;">0 | 0%</div></div>
    <div><span class="muted">صافي الربح/الخسارة</span><div id="netPnl" style="font-size:16px;font-weight:800;">$0.00</div></div>
    <a class="btn blue" href="/api/trades.csv" target="_blank">تحميل CSV</a>
  </div>

  <div class="card">
    <div class="row" style="margin-bottom:6px;">
      <strong>🔎 العملات المكتشفة حديثاً في السوق</strong>
      <span id="discCount" class="badge">0 عملة</span>
    </div>
    <div id="discoveredBox" class="muted">بانتظار رصد عملات خارج القائمة الأساسية...</div>
  </div>

  <div class="card"><strong>🐋 رادار الحيتان وتدفق السيولة</strong><div id="whales"></div></div>
  <div class="card"><strong>سجل العمليات</strong><div id="logs"></div></div>

  <script>
    async function refresh() {
      const r = await fetch('/api/state');
      const d = await r.json();
      document.getElementById('statusTxt').textContent = (d.botRunning ? 'البوت + رادار الحيتان يعمل 24/7' : 'البوت متوقف مؤقتاً');
      document.getElementById('bal').textContent = '$' + Number(d.balance || 0).toFixed(2);
      const s = d.summaryStats || {};
      const wr = typeof s.winRate === 'number' ? s.winRate : (d.totalClosed ? Math.round((d.wins / d.totalClosed) * 100) : 0);
      document.getElementById('st').textContent = d.totalClosed + ' | ' + wr + '%';

      const net = Number(s.netPnl || 0);
      const netEl = document.getElementById('netPnl');
      netEl.textContent = (net >= 0 ? '+' : '') + '$' + net.toFixed(2);
      netEl.className = net >= 0 ? 'up' : 'down';

      const disc = d.discoveredSymbols || [];
      document.getElementById('discCount').textContent = disc.length + ' عملة';
      document.getElementById('scanTxt').textContent = 'إجمالي الأزواج المراقبة: ' + ((d.activeSymbols || []).length) + (d.lastMarketScanAt ? ' • آخر مسح: ' + new Date(d.lastMarketScanAt).toLocaleTimeString('ar-SA') : '');

      document.getElementById('discoveredBox').innerHTML = disc.length
        ? disc.map(x => '<div class="item"><b>' + x.symbol + '</b> — <span class="cyan">' + (x.reason || '') + '</span></div>').join('')
        : 'لا توجد عملات إضافية مكتشفة حالياً؛ المسح التلقائي مستمر.';

      const wHtml = Object.values(d.whaleSignals || {}).filter(Boolean).map(w =>
        '<div class="item"><b>' + w.symbol + '</b>' + (w.isDiscovered ? '<span class="badge">مكتشفة</span>' : '') + ': ' + w.label + ' (قوة: ' + w.whaleScore + ' | BID ' + w.bidPct + '%)</div>'
      ).join('');
      document.getElementById('whales').innerHTML = wHtml || '<div class="item">جاري مسح السيولة...</div>';
      document.getElementById('logs').innerHTML = (d.logs || []).slice(0,15).map(l => '<div class="item"><span class="cyan">[' + l.agent + ']</span> ' + l.msg + '</div>').join('');
    }
    async function toggleBot() { await fetch('/api/toggle', { method:'POST' }); refresh(); }
    async function killAll() { await fetch('/api/kill', { method:'POST' }); refresh(); }
    refresh();
    setInterval(refresh, 2500);
  </script>
</body>
</html>`);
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
setInterval(scanMarketForWhales, 45000);
setInterval(pollPricesAndTrade, 2500);
setInterval(pollWhaleRadarCycle, 1500);
setInterval(saveState, 15000);

server.listen(PORT, () => {
  addLog("SWARM", `تم تشغيل محرك GROK WHALE CLOUD 24/7 على المنفذ ${PORT} مع رادار المسح الشامل`);
});
