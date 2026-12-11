// GROK QUANT DESK — 24/7 Cloud Engine v2 (Node.js)
// يجمع بين: زخم 30 ثانية + التباين النصفي (Skew) + رادار الحيتان وتدفق السيولة الفعلي (Whale & Liquidity Flow)

const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = process.env.PORT || 3000;
const STATE_FILE = path.join(__dirname, "state.json");

const SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "AVAXUSDT", "XRPUSDT", "DOGEUSDT", "SUIUSDT"];
const BASE_PRICES = {
  BTCUSDT: 92450,
  ETHUSDT: 3320,
  SOLUSDT: 214,
  AVAXUSDT: 42.5,
  XRPUSDT: 2.45,
  DOGEUSDT: 0.41,
  SUIUSDT: 4.25
};

let state = {
  balance: 100.0,
  initialBalance: 100.0,
  botRunning: true,
  mode: "multi", // "focus" | "multi"
  activeSymbol: "BTCUSDT",
  prices: { ...BASE_PRICES },
  ticks: Object.fromEntries(SYMBOLS.map(s => [s, []])),
  whaleSignals: Object.fromEntries(SYMBOLS.map(s => [s, null])),
  whaleAlerts: [],
  positions: [],
  logs: [],
  tradeHistory: [],
  wins: 0,
  totalClosed: 0,
  params: { sizePct: 20, conf: 65, sl: 0.8, tp: 1.6 },
  lastTradeAt: 0,
  liveFeedConnected: false,
  startedAt: new Date().toISOString()
};

function loadState() {
  try {
    if (fs.existsSync(STATE_FILE)) {
      const saved = JSON.parse(fs.readFileSync(STATE_FILE, "utf8"));
      state = {
        ...state,
        ...saved,
        prices: { ...BASE_PRICES, ...(saved.prices || {}) },
        whaleAlerts: Array.isArray(saved.whaleAlerts) ? saved.whaleAlerts : [],
        tradeHistory: Array.isArray(saved.tradeHistory) ? saved.tradeHistory : []
      };
      addLog("SYSTEM", "تمت استعادة الحالة ورادار الحيتان بنجاح");
    }
  } catch (err) {
    console.error("Failed to load state:", err.message);
  }
}

function saveState() {
  try {
    const snapshot = {
      balance: state.balance,
      initialBalance: state.initialBalance,
      botRunning: state.botRunning,
      mode: state.mode,
      activeSymbol: state.activeSymbol,
      prices: state.prices,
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

function addLog(agent, msg) {
  const time = new Date().toISOString();
  state.logs.unshift({ agent, msg, time });
  if (state.logs.length > 80) state.logs.pop();
  console.log(`[${time}] [${agent}] ${msg}`);
}

// رادار الحيتان وتدفق السيولة (Whale & Liquidity Detector)
// يقيس: 1) صافي تدفق الشراء/البيع الحقيقي (Taker Buy vs Sell) 2) الصفقات الفردية الكبيرة (Whale Trades)
// 3) اختلال جدران الأوامر في دفتر الطلبات (Orderbook Bid/Ask Imbalance)
async function scanWhaleFlow(symbol) {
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
      // في Binance: isBuyerMaker = false تعني أن المشتري ضرب سعر العرض (شراء سوقي عدواني Taker Buy)
      if (!t.isBuyerMaker) buyVolUsd += usd;
      else sellVolUsd += usd;
    }

    // معاملات حساسية رادار الحيتان:
    // WHALE_MULTIPLIER: مضاعف متوسط الصفقات (رفعه يزيد الصرامة مثل 8 أو 10)
    // MIN_WHALE_USD: الحد الأدنى بالدولار لاعتبار الصفقة حوتاً (رفعه يزيد الصرامة)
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

    // تحليل دفتر الأوامر (Orderbook Bid/Ask Walls)
    let bidWallUsd = 0;
    let askWallUsd = 0;
    for (const [p, q] of (depth.bids || [])) bidWallUsd += parseFloat(p) * parseFloat(q);
    for (const [p, q] of (depth.asks || [])) askWallUsd += parseFloat(p) * parseFloat(q);

    const totalFlow = buyVolUsd + sellVolUsd;
    const flowRatio = totalFlow > 0 ? (buyVolUsd - sellVolUsd) / totalFlow : 0; // -1 إلى +1
    const totalBook = bidWallUsd + askWallUsd;
    const bookImbalance = totalBook > 0 ? (bidWallUsd - askWallUsd) / totalBook : 0; // -1 إلى +1

    const netWhaleUsd = whaleBuyUsd - whaleSellUsd;
    const whaleBias = (whaleBuyUsd + whaleSellUsd) > 0
      ? netWhaleUsd / (whaleBuyUsd + whaleSellUsd)
      : flowRatio;

    // مؤشر ضغط الحيتان المركب (-100 إلى +100)
    const whaleScore = Math.max(-100, Math.min(100, Math.round((flowRatio * 45) + (whaleBias * 35) + (bookImbalance * 20))));

    let label = "سيولة متوازنة";
    if (whaleScore >= 25) label = "🐋 دخول حيتان شراء";
    else if (whaleScore <= -25) label = "🐋 تصريف حيتان بيع";

    const sig = {
      symbol,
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

    // عتبة التنبيه: ALERT_SCORE_MIN و ALERT_MIN_WHALES و COOLDOWN_MS (تقليلها يسرّع الاستجابة)
    const ALERT_SCORE_MIN = 35;
    const ALERT_MIN_WHALES = 2;
    const COOLDOWN_MS = 20000;

    // تسجيل تنبيه حيتان إذا رُصد تدفق كبير واضح
    if (Math.abs(whaleScore) >= ALERT_SCORE_MIN && whaleCount >= ALERT_MIN_WHALES) {
      const lastAlert = state.whaleAlerts[0];
      const tooSoon = lastAlert && lastAlert.symbol === symbol && (Date.now() - new Date(lastAlert.time).getTime() < COOLDOWN_MS);
      if (!tooSoon) {
        const alertObj = {
          symbol,
          side: whaleScore > 0 ? "BUY" : "SELL",
          score: whaleScore,
          largestUsd: sig.largestUsd,
          count: whaleCount,
          time: new Date().toISOString()
        };
        state.whaleAlerts.unshift(alertObj);
        if (state.whaleAlerts.length > 30) state.whaleAlerts.pop();
        addLog("WHALE", `${whaleScore > 0 ? "🐋 ضخ شراء" : "🐋 ضغط بيع"} على ${symbol} | قوة: ${whaleScore} | أكبر صفقة: $${sig.largestUsd.toLocaleString()}`);
      }
    }

    state.whaleSignals[symbol] = sig;
    return sig;
  } catch (e) {
    // محاكاة احتياطية متسقة مع آخر حركة سعر
    const prev = state.whaleSignals[symbol];
    const drift = Math.round((Math.random() - 0.48) * 30);
    const whaleScore = Math.max(-85, Math.min(85, (prev ? Math.round(prev.whaleScore * 0.6) : 0) + drift));
    const bidPct = Math.max(25, Math.min(75, 50 + Math.round(whaleScore * 0.25)));
    const sig = {
      symbol,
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

  // عتبات الدخول الكمّي مع الحيتان (لصرامة أعلى ارفعها، للاستجابة الأسرع خفّضها قليلاً)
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
  const cur = state.prices[p.symbol];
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
  state.prices[symbol] = price;
  state.ticks[symbol].push({ p: price, t: Date.now() });
  if (state.ticks[symbol].length > 90) state.ticks[symbol].shift();
  checkPositions();
}

async function pollPricesAndTrade() {
  try {
    const res = await fetch("https://api.binance.com/api/v3/ticker/price");
    if (res.ok) {
      const list = await res.json();
      const map = new Map(list.map(x => [x.symbol, parseFloat(x.price)]));
      for (const sym of SYMBOLS) {
        if (map.has(sym)) pushTick(sym, map.get(sym));
      }
      state.liveFeedConnected = true;
    } else {
      throw new Error("HTTP " + res.status);
    }
  } catch (e) {
    state.liveFeedConnected = false;
    for (const sym of SYMBOLS) {
      const prev = state.prices[sym] || BASE_PRICES[sym];
      const shock = (Math.random() - 0.494) * 0.0024;
      const dec = sym === "BTCUSDT" ? 2 : (sym === "DOGEUSDT" ? 4 : 3);
      const next = +(prev * (1 + shock)).toFixed(dec);
      pushTick(sym, next);
    }
  }

  if (state.botRunning && Date.now() - state.lastTradeAt > 4500) {
    const pool = state.mode === "focus" ? [state.activeSymbol] : SYMBOLS;
    for (const sym of pool) {
      const q = computeQuantMetrics(sym);
      if ((q.side === "LONG" || q.side === "SHORT") && q.confidence >= state.params.conf) {
        if (openPosition(sym, q.side, "WHALE+QUANT")) break;
      }
    }
  }
}

let whaleScanCursor = 0;
async function pollWhaleRadarCycle() {
  const sym = SYMBOLS[whaleScanCursor % SYMBOLS.length];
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
    return res.end(JSON.stringify({ ok: true, botRunning: state.botRunning, uptimeSec: Math.round(process.uptime()) }));
  }

  if (req.url === "/api/state" && req.method === "GET") {
    const metrics = {};
    for (const sym of SYMBOLS) metrics[sym] = computeQuantMetrics(sym);
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
    return res.end(JSON.stringify({
      balance: state.balance,
      initialBalance: state.initialBalance,
      botRunning: state.botRunning,
      mode: state.mode,
      liveFeedConnected: state.liveFeedConnected,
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
    .row { display:flex; justify-content:space-between; align-items:center; gap:8px; }
    .btn { border:none; border-radius:10px; padding:8px 12px; font-weight:700; cursor:pointer; }
    .green { background:#10b981; color:#04100a; }
    .red { background:#f43f5e; color:#fff; }
    .cyan { color:#22d3ee; } .up { color:#10b981; } .down { color:#f43f5e; }
    .item { padding:7px 0; border-bottom:1px solid rgba(148,163,184,.12); font-size:12px; }
  </style>
</head>
<body>
  <div class="card row">
    <div>
      <strong>🐋 GROK WHALE CLOUD 24/7</strong>
      <div id="statusTxt" style="font-size:12px;color:#94a3b8;">جاري الاتصال...</div>
    </div>
    <div>
      <button class="btn green" onclick="toggleBot()">تشغيل/إيقاف</button>
      <button class="btn red" onclick="killAll()">طوارئ</button>
    </div>
  </div>
  <div class="card row">
    <div><span style="font-size:11px;color:#94a3b8;">الرصيد</span><div id="bal" style="font-size:20px;font-weight:800;">$0.00</div></div>
    <div><span style="font-size:11px;color:#94a3b8;">الصفقات / الفوز</span><div id="st" class="cyan" style="font-size:16px;font-weight:800;">0 | 0%</div></div>
  </div>
  <div class="card"><strong>🐋 رادار الحيتان وتدفق السيولة</strong><div id="whales"></div></div>
  <div class="card"><strong>سجل العمليات</strong><div id="logs"></div></div>
  <script>
    async function refresh() {
      const r = await fetch('/api/state');
      const d = await r.json();
      document.getElementById('statusTxt').textContent = (d.botRunning ? 'البوت + رادار الحيتان يعمل 24/7' : 'البوت متوقف مؤقتاً');
      document.getElementById('bal').textContent = '$' + d.balance.toFixed(2);
      const wr = d.totalClosed ? Math.round((d.wins / d.totalClosed) * 100) : 0;
      document.getElementById('st').textContent = d.totalClosed + ' | ' + wr + '%';
      const wHtml = Object.values(d.whaleSignals || {}).filter(Boolean).map(w =>
        '<div class="item"><b>'+w.symbol+'</b>: '+w.label+' (قوة: '+w.whaleScore+' | BID '+w.bidPct+'%)</div>'
      ).join('');
      document.getElementById('whales').innerHTML = wHtml || '<div class="item">جاري مسح السيولة...</div>';
      document.getElementById('logs').innerHTML = d.logs.slice(0,15).map(l => '<div class="item"><span class="cyan">['+l.agent+']</span> '+l.msg+'</div>').join('');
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
for (const sym of SYMBOLS) {
  const base = state.prices[sym] || BASE_PRICES[sym];
  for (let i = 30; i >= 0; i--) {
    state.ticks[sym].push({
      p: +(base * (1 + (Math.random() - 0.5) * 0.003)).toFixed(sym === "BTCUSDT" ? 2 : (sym === "DOGEUSDT" ? 4 : 3)),
      t: now - i * 1000
    });
  }
}

setInterval(pollPricesAndTrade, 2500);
setInterval(pollWhaleRadarCycle, 1500);
setInterval(saveState, 15000);

server.listen(PORT, () => {
  addLog("SWARM", `تم تشغيل محرك GROK WHALE CLOUD 24/7 على المنفذ ${PORT}`);
});