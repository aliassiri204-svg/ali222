// WHALE RADAR V5 — تداول ورقي فقط، لا يرسل أي أوامر إلى Binance
‎// يحتاج Node.js 22+ (لوجود WebSocket المدمج). بدون مكتبات خارجية.
// ADMIN_TOKEN: كلمة سر أزرار التحكم (بدونها الأزرار معطلة).
"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");

const CFG = {
  port: Number(process.env.PORT || 3000),
  stateFile: process.env.STATE_FILE || path.join(__dirname, "state-v5.json"),
  token: process.env.ADMIN_TOKEN || "",
  ws: "wss://data-stream.binance.vision/stream",
  rest: "https://data-api.binance.vision",
  core: ["BTCUSDT","ETHUSDT","SOLUSDT","AVAXUSDT","XRPUSDT","DOGEUSDT","SUIUSDT"],
  maxExtra: 8,
  initialBalance: 100,
  fee: 0.001,            // 0.1% لكل جهة
  slippage: 0.0002,      // 0.02% لكل جهة، إضافة إلى فرق العرض والطلب
  sl: 0.008, tp: 0.016,
  riskPerTrade: 0.01,    // الخسارة المستهدفة عند الوقف
  maxPositions: 3,
  dailyLossLimit: 0.03,
  cooldownMs: 10 * 60e3,
  warmupMs: 15 * 60e3,   // لا تداول قبل 15 دقيقة بيانات متصلة
  quoteStaleMs: 10e3,
  feedStaleMs: 5e3,
  whaleFloorUsd: 10000,
  minSamples: 500
};

const state = {
  balance: CFG.initialBalance, running: true, positions: [], history: [],
  cooldown: {}, day: "", dayStart: CFG.initialBalance, logs: []
};
const market = new Map();
let ws = null, lastMessageAt = 0, extras = [], msgId = 1;

function log(msg) {
  state.logs.unshift({ time: new Date().toISOString(), msg });
  state.logs.length = Math.min(state.logs.length, 60);
  console.log(msg);
}

function save() {
  try {
    fs.writeFileSync(CFG.stateFile + ".tmp", JSON.stringify(state));
    fs.renameSync(CFG.stateFile + ".tmp", CFG.stateFile);
  } catch (e) { console.error("save:", e.message); }
}

function load() {
  if (!fs.existsSync(CFG.stateFile)) return;
  try { Object.assign(state, JSON.parse(fs.readFileSync(CFG.stateFile, "utf8"))); }
  catch (e) {
‎    // لا نكتب فوق ملف تالف: نحفظ نسخة منه
    fs.renameSync(CFG.stateFile, CFG.stateFile + ".corrupt-" + Date.now());
    console.error("ملف الحالة تالف:", e.message);
  }
}

function sym(s) {
  if (!market.has(s)) market.set(s, { buckets: [], sizes: [], sizeAt: 0, threshold: null, since: null, quote: null });
  return market.get(s);
}

function resetData() {
  for (const m of market.values()) { m.buckets = []; m.since = null; m.quote = null; }
}

‎// حد الحوت = أعلى 1% من أحجام صفقات العملة نفسها (بحد أدنى ثابت)
function updateThreshold(m, usd) {
  m.sizes.push(usd);
  if (m.sizes.length > 3000) m.sizes.shift();
  if (m.sizes.length >= CFG.minSamples && ++m.sizeAt >= 100 || m.sizes.length === CFG.minSamples) {
    const sorted = [...m.sizes].sort((a, b) => a - b);
    m.threshold = Math.max(CFG.whaleFloorUsd, sorted[Math.floor(sorted.length * 0.99)]);
    m.sizeAt = 0;
  }
}

function onTrade(s, price, qty, buyerIsMaker, t) {
  if (!(price > 0 && qty > 0)) return;
  const m = sym(s), usd = price * qty, sec = Math.floor(t / 1000) * 1000;
  if (m.since === null) m.since = t;
  let b = m.buckets[m.buckets.length - 1];
  if (!b || sec > b.t) {
    b = { t: sec, c: price, buy: 0, sell: 0, wBuy: 0, wSell: 0, wCount: 0 };
    m.buckets.push(b);
  }
  b.c = price;
  const side = buyerIsMaker ? "sell" : "buy";
  b[side] += usd;
  if (m.threshold && usd >= m.threshold) {
    b[side === "buy" ? "wBuy" : "wSell"] += usd;
    b.wCount++;
  }
  updateThreshold(m, usd);
  while (m.buckets.length && m.buckets[0].t < sec - 16 * 60e3) m.buckets.shift();
}

function onQuote(s, bid, ask, now = Date.now()) {
  if (!(bid > 0 && ask >= bid)) return;
  sym(s).quote = { bid, ask, at: now };
  checkExit(s, now);
}

function windowStats(m, ms, now) {
  let buy = 0, sell = 0, wBuy = 0, wSell = 0, wCount = 0, ref = null;
  for (const b of m.buckets) {
    if (b.t <= now - ms) { ref = b.c; continue; }
    if (ref === null) ref = b.c;
    buy += b.buy; sell += b.sell; wBuy += b.wBuy; wSell += b.wSell; wCount += b.wCount;
  }
  const last = m.buckets.length ? m.buckets[m.buckets.length - 1].c : null;
  return {
    flow: buy + sell ? (buy - sell) / (buy + sell) : 0,
    whaleNet: wBuy - wSell, wCount,
    move: ref && last ? last / ref - 1 : 0
  };
}

function signal(s, now = Date.now()) {
  const m = market.get(s);
  if (!m || !m.threshold || m.since === null || now - m.since < CFG.warmupMs) return { side: "WARMUP" };
  const a = windowStats(m, 60e3, now), b = windowStats(m, 5 * 60e3, now), c = windowStats(m, 15 * 60e3, now);
  const agree = d => d * a.flow > 0.1 && d * b.flow > 0.1 && d * c.flow > 0 &&
    b.wCount >= 3 && d * b.whaleNet > 0 && d * b.move > 0.0015;
  return { side: agree(1) ? "LONG" : agree(-1) ? "SHORT" : "HOLD", flow1: a.flow, flow5: b.flow, flow15: c.flow, whales: b.wCount };
}

function fresh(s, now) {
  const m = market.get(s);
  return !!(m && m.quote && now - m.quote.at <= CFG.quoteStaleMs && now - lastMessageAt <= CFG.feedStaleMs);
}

function rollDay(now) {
  const day = new Date(now).toISOString().slice(0, 10);
  if (state.day !== day) { state.day = day; state.dayStart = state.balance; }
}

‎// سعر التنفيذ: نشتري على ask ونبيع على bid، مع الانزلاق
function fill(q, buying) { return buying ? q.ask * (1 + CFG.slippage) : q.bid * (1 - CFG.slippage); }

function open(s, side, now = Date.now()) {
  rollDay(now);
  if (!state.running || !fresh(s, now)) return false;
  if (state.positions.length >= CFG.maxPositions || state.positions.some(p => p.symbol === s)) return false;
  if ((state.cooldown[s] || 0) > now) return false;
  if (state.balance <= state.dayStart * (1 - CFG.dailyLossLimit)) return false;
  const used = state.positions.reduce((x, p) => x + p.notional, 0);
  const byRisk = state.balance * CFG.riskPerTrade / (CFG.sl + 2 * (CFG.fee + CFG.slippage));
‎  // بدون رافعة: مجموع الصفقات لا يتجاوز الرصيد
  const notional = Math.min(byRisk, state.balance / CFG.maxPositions, state.balance - used);
  if (notional < 5) return false;
  const long = side === "LONG", entry = fill(market.get(s).quote, long);
  state.positions.push({
    symbol: s, side, entry, notional, qty: notional / entry,
    sl: entry * (long ? 1 - CFG.sl : 1 + CFG.sl),
    tp: entry * (long ? 1 + CFG.tp : 1 - CFG.tp),
    openedAt: new Date(now).toISOString()
  });
  log("فتح ورقي " + side + " " + s);
  save();
  return true;
}

function close(p, reason, now) {
  rollDay(now);
  const long = p.side === "LONG", exit = fill(market.get(p.symbol).quote, !long);
  const gross = (long ? exit - p.entry : p.entry - exit) * p.qty;
  const fees = (p.entry + exit) * p.qty * CFG.fee;
  const pnl = gross - fees;
  state.balance += pnl;
  state.positions.splice(state.positions.indexOf(p), 1);
  state.history.unshift({ ...p, exit, fees, pnl, reason, closedAt: new Date(now).toISOString() });
  if (pnl < 0) state.cooldown[p.symbol] = now + CFG.cooldownMs;
  log("إغلاق " + p.symbol + " " + reason + " | " + pnl.toFixed(3) + "$");
  save();
}

function checkExit(s, now) {
  const p = state.positions.find(x => x.symbol === s);
  if (!p) return;
  const q = market.get(s).quote, long = p.side === "LONG", px = long ? q.bid : q.ask;
  if (long ? px <= p.sl : px >= p.sl) close(p, "SL", now);
  else if (long ? px >= p.tp : px <= p.tp) close(p, "TP", now);
}

function wanted() {
  return [...new Set([...CFG.core, ...extras, ...state.positions.map(p => p.symbol)])];
}

const streams = list => list.flatMap(s => [s.toLowerCase() + "@aggTrade", s.toLowerCase() + "@bookTicker"]);
let subscribed = new Set();

function syncSubscriptions() {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  const next = new Set(wanted());
  const add = [...next].filter(s => !subscribed.has(s)), drop = [...subscribed].filter(s => !next.has(s));
  if (add.length) ws.send(JSON.stringify({ method: "SUBSCRIBE", params: streams(add), id: msgId++ }));
  if (drop.length) ws.send(JSON.stringify({ method: "UNSUBSCRIBE", params: streams(drop), id: msgId++ }));
  for (const s of drop) market.delete(s);
  subscribed = next;
}

function connect() {
  const socket = new WebSocket(CFG.ws);
  ws = socket;
  socket.onopen = () => { subscribed = new Set(); resetData(); syncSubscriptions(); log("متصل ببيانات Binance"); };
  socket.onmessage = ev => {
    try {
      const d = JSON.parse(ev.data).data;
      if (!d || !d.s || !subscribed.has(d.s)) return;
      lastMessageAt = Date.now();
      if (d.e === "aggTrade") onTrade(d.s, +d.p, +d.q, d.m, d.T);
      else if (d.b && d.a) onQuote(d.s, +d.b, +d.a);
    } catch (e) { console.error("message:", e.message); }
  };
  socket.onerror = () => {};
  socket.onclose = () => {
    if (ws !== socket) return;
    ws = null; resetData();
    log("انقطعت البيانات: توقف فتح الصفقات");
    setTimeout(connect, 5000);
  };
}

async function discover() {
  try {
    const r = await fetch(CFG.rest + "/api/v3/ticker/24hr", { signal: AbortSignal.timeout(10000) });
    if (!r.ok) throw new Error("HTTP " + r.status);
    const stable = /^(USDC|FDUSD|TUSD|USDP|EUR|DAI|USD1|USDE)USDT$/;
    extras = (await r.json())
      .filter(x => /^[A-Z0-9]+USDT$/.test(x.symbol) && !stable.test(x.symbol) && !CFG.core.includes(x.symbol))
      .filter(x => +x.quoteVolume >= 20e6 && Math.abs(+x.priceChangePercent) >= 3)
      .sort((a, b) => +b.quoteVolume - +a.quoteVolume)
      .slice(0, CFG.maxExtra).map(x => x.symbol);
    syncSubscriptions();
  } catch (e) { log("تعذر مسح السوق: " + e.message); }
}

function tick() {
‎  // إغلاق ثنائي الاتجاه للاتصال الصامت
  if (ws && ws.readyState === WebSocket.OPEN && lastMessageAt && Date.now() - lastMessageAt > 30e3) {
    lastMessageAt = Date.now(); ws.close();
  }
  for (const s of wanted()) {
    const sig = signal(s);
    if (sig.side === "LONG" || sig.side === "SHORT") open(s, sig.side);
  }
}

function snapshot() {
  const now = Date.now(), wins = state.history.filter(t => t.pnl > 0).length;
  return {
    running: state.running, balance: state.balance,
    feed: now - lastMessageAt <= CFG.feedStaleMs,
    closed: state.history.length,
    winRate: state.history.length ? wins / state.history.length * 100 : 0,
    fees: state.history.reduce((a, t) => a + t.fees, 0),
    markets: wanted().map(s => {
      const m = market.get(s), q = m && m.quote;
      return {
        symbol: s, price: q ? (q.bid + q.ask) / 2 : null, threshold: m ? m.threshold : null,
        warmup: m && m.since ? Math.min(100, Math.floor((now - m.since) / CFG.warmupMs * 100)) : 0,
        ...signal(s, now)
      };
    }),
    positions: state.positions, history: state.history.slice(0, 20), logs: state.logs.slice(0, 15)
  };
}

const HTML = `<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Whale Radar V5</title>
<style>body{margin:0;padding:14px;background:#050811;color:#f8fafc;font-family:system-ui,Tahoma,sans-serif}
section{background:#0d1426;border:1px solid #1e4560;border-radius:14px;padding:12px;margin-bottom:10px}
h2{font-size:15px;margin:0 0 8px;color:#22d3ee}div{font-size:13px;padding:3px 0}
button,a{background:#123047;color:#22d3ee;border:1px solid #22d3ee;border-radius:8px;padding:8px 12px;text-decoration:none;font-size:13px}</style></head><body>
<section><h2>🐋 Whale Radar V5 — تداول ورقي</h2><div id="top">جارٍ الاتصال...</div>
<button onclick="act('toggle')">تشغيل/إيقاف</button> <button onclick="act('kill')">طوارئ</button> <a href="/api/trades.csv">CSV</a></section>
<section><h2>الأسواق</h2><div id="markets"></div></section>
<section><h2>الصفقات المفتوحة</h2><div id="positions"></div></section>
<section><h2>آخر الصفقات المغلقة</h2><div id="history"></div></section>
<section><h2>السجل</h2><div id="logs"></div></section>
<script>
const $=id=>document.getElementById(id);
function rows(id,list){$(id).replaceChildren(...(list.length?list:["—"]).map(t=>{const d=document.createElement("div");d.textContent=t;return d}))}
async function act(a){const t=prompt("كلمة سر التحكم");if(!t)return;
const r=await fetch("/api/"+a,{method:"POST",headers:{"x-admin-token":encodeURIComponent(t)}});if(!r.ok)alert("مرفوض");refresh()}
async function refresh(){try{const d=await(await fetch("/api/state")).json();
$("top").textContent=(d.feed?"🟢 بيانات حية":"🔴 لا توجد بيانات، التداول متوقف")+" • "+(d.running?"يعمل":"متوقف")+" • الرصيد $"+d.balance.toFixed(2)+" • صفقات "+d.closed+" • فوز "+d.winRate.toFixed(0)+"% • رسوم $"+d.fees.toFixed(2);
rows("markets",d.markets.map(m=>m.symbol+" | "+(m.price??"—")+" | "+(m.side==="WARMUP"?"تجهيز "+m.warmup+"%":m.side+" • تدفق 5د "+(m.flow5*100).toFixed(0)+"% • حيتان "+m.whales)));
rows("positions",d.positions.map(p=>p.symbol+" "+p.side+" | دخول "+p.entry.toPrecision(6)+" | $"+p.notional.toFixed(2)));
rows("history",d.history.map(t=>t.symbol+" "+t.side+" "+t.reason+" | "+t.pnl.toFixed(3)+"$"));
rows("logs",d.logs.map(l=>l.msg))}catch(e){$("top").textContent="🔴 تعذر الاتصال بالخادم"}}
refresh();setInterval(refresh,3000);
</script></body></html>`;

function handler(req, res) {
  const p = req.url.split("?")[0];
  const send = (code, type, body) => { res.writeHead(code, { "Content-Type": type + "; charset=utf-8", "Cache-Control": "no-store" }); res.end(body); };
  const json = (code, o) => send(code, "application/json", JSON.stringify(o));
  if (req.method === "GET" && p === "/") return send(200, "text/html", HTML);
  if (req.method === "GET" && p === "/health") return json(200, { ok: true, feed: Date.now() - lastMessageAt <= CFG.feedStaleMs });
  if (req.method === "GET" && p === "/api/state") return json(200, snapshot());
  if (req.method === "GET" && p === "/api/trades.csv") {
    const cols = ["symbol","side","entry","exit","notional","fees","pnl","reason","openedAt","closedAt"];
    return send(200, "text/csv", "\uFEFF" + [cols.join(","), ...state.history.map(t => cols.map(c => t[c]).join(","))].join("\n"));
  }
  if (req.method === "POST" && (p === "/api/toggle" || p === "/api/kill")) {
    if (!CFG.token || req.headers["x-admin-token"] !== encodeURIComponent(CFG.token)) return json(401, { ok: false });
    if (p === "/api/toggle") state.running = !state.running;
    else {
      state.running = false;
      const now = Date.now();
      for (const x of [...state.positions]) if (fresh(x.symbol, now)) close(x, "KILL", now);
    }
    save();
    return json(200, { ok: true, running: state.running, stillOpen: state.positions.length });
  }
  json(404, { ok: false });
}

if (require.main === module) {
  if (typeof WebSocket === "undefined") { console.error("يحتاج Node.js 22 أو أحدث"); process.exit(1); }
  load();
  http.createServer(handler).listen(CFG.port, "0.0.0.0", () => log("V5 يعمل على المنفذ " + CFG.port));
  connect();
  discover();
  setInterval(tick, 1000);
  setInterval(discover, 5 * 60e3);
  process.on("SIGTERM", () => { save(); process.exit(0); });
}

module.exports = { CFG, state, market, onTrade, onQuote, signal, open, handler, setFeed: t => { lastMessageAt = t; } };
