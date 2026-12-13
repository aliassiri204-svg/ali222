// WHALE RADAR V12 — تداول ورقي فقط، لا يرسل أوامر إلى Binance
// يحتاج Node.js 22+ (لوجود WebSocket المدمج). بدون مكتبات خارجية.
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
  // العملات الكبيرة والمستقرة المستبعدة
  exclude: ["BTC","ETH","BNB","SOL","XRP","DOGE","ADA","TRX","AVAX","LINK","LTC","BCH","DOT","SUI","TON",
    "WBTC","WBETH","BNSOL","PAXG","XAUT","USDC","FDUSD","TUSD","USDP","EUR","DAI","USD1","USDE","XUSD","RLUSD","BFUSD"].map(x => x + "USDT"),
  minVolume: 5e6,        // أقل سيولة يومية بالدولار
  minRange: 0.05,        // أقل حركة يومية (أعلى/أدنى سعر)
  radarSize: 200,        // عدد العملات التي يراقبها الرادار (الأعلى تداولاً)
  whaleUsd: Number(process.env.WHALE_USD || 1e5),
  flowMs: 60e3,          // نافذة تجميع مشتريات أو مبيعات الحوت
  dominance: 0.75,       // نسبة الاتجاه من إجمالي تداول النافذة
  repeatMs: 5 * 60e3,    // لا يتكرر تنبيه نفس العملة والاتجاه خلالها
  observeUsd: 5e4,       // المختبر يرصد من هذا المبلغ (بدون تداول)
  minStudies: 30,        // أقل عدد حالات قبل أن يرفض المختبر نوعاً خاسراً
  followMs: 10 * 60e3,   // مدة متابعة عملة الحوت
  entryWindowMs: 60e3,   // مهلة الدخول بعد رصد الحوت
  maxChase: 0.01,        // لا دخول إذا ابتعد السعر أكثر من 1%
  maxAdverse: 0.005,     // إلغاء الإشارة إذا تحرك السعر ضدها 0.5%
  maxSpread: 0.003,      // رفض الدخول إذا تجاوز فرق العرض والطلب 0.3%
  initialBalance: 100,
  fee: 0.001,            // 0.1% لكل جهة
  slippage: 0.0002,      // 0.02% لكل جهة، إضافة إلى فرق العرض والطلب
  stopUsd: 2,            // صافي الخسارة المستهدفة للصفقة (بعد الرسوم)
  targetUsd: 3,          // صافي الربح المستهدف للصفقة (بعد الرسوم)
  marginUsd: 50,         // المبلغ المحجوز لكل صفقة
  leverage: [3, 5],      // رافعة ورقية: الصفقة الأولى 3x، والثانية على عملة أخرى 5x
  maxHoldMs: 10 * 60e3,  // إغلاق الصفقة بعد 10 دقائق
  confirm: 0.001,        // لا دخول حتى يتحرك السعر 0.1% مع الحوت
  maxPositions: 2,
  dailyLossUsd: 20,      // قفل التداول عند خسارة 20$ في اليوم
  cooldownMs: 10 * 60e3,
  quoteStaleMs: 10e3,
  feedStaleMs: 5e3,
  historyLimit: 5000,
  studiesLimit: 3000,
  timezone: "Asia/Riyadh",
};

const state = {
  balance: CFG.initialBalance, running: true, positions: [], history: [],
  cooldown: {}, whales: [], studies: [], day: "", dayStart: CFG.initialBalance, dailyLocked: false, logs: []
};
const market = new Map();
let ws = null, lastMessageAt = 0, socketOpenedAt = 0, reconnectDelay = 5000, radar = [], msgId = 1, pending = [];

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
  try {
    const saved = JSON.parse(fs.readFileSync(CFG.stateFile, "utf8"));
    if (!saved || typeof saved !== "object" || !Number.isFinite(Number(saved.balance))) throw new Error("بنية ملف الحالة غير صالحة");
    Object.assign(state, saved);
    for (const key of ["positions", "history", "whales", "studies", "logs"]) if (!Array.isArray(state[key])) state[key] = [];
    if (!state.cooldown || typeof state.cooldown !== "object") state.cooldown = {};
    state.balance = Math.max(0, Number(state.balance));
    state.positions = state.positions.filter(p => p && typeof p.symbol === "string" && ["LONG", "SHORT"].includes(p.side) && Number.isFinite(p.entry) && Number.isFinite(p.qty));
    state.history = state.history.slice(0, CFG.historyLimit);
    state.studies = state.studies.slice(0, CFG.studiesLimit);
  } catch (e) {
    // لا نكتب فوق ملف تالف: نحفظ نسخة منه
    try { fs.renameSync(CFG.stateFile, CFG.stateFile + ".corrupt-" + Date.now()); } catch {}
    console.error("ملف الحالة تالف:", e.message);
  }
}

function newMarket() { return { quote: null, flow: [], buy: 0, sell: 0, last: {}, seen: {}, px: 0, pxAt: 0 }; }

function sym(s) {
  if (!market.has(s)) market.set(s, newMarket());
  return market.get(s);
}

function resetData() {
  for (const s of market.keys()) market.set(s, newMarket());
}

// الحوت: مشتريات (أو مبيعات) مجموعها يبلغ حد الحوت خلال دقيقة، وهي الغالبة على التداول
function onTrade(s, price, qty, buyerIsMaker, t, now = Date.now()) {
  if (!(price > 0 && qty > 0)) return;
  const m = sym(s), side = buyerIsMaker ? "sell" : "buy", sec = Math.floor(t / 1000);
  let b = m.flow[m.flow.length - 1];
  if (!b || b.sec !== sec) m.flow.push(b = { sec, buy: 0, sell: 0 });
  b[side] += price * qty;
  m[side] += price * qty;
  m.px = price; m.pxAt = now;
  while (m.flow[0].sec <= sec - CFG.flowMs / 1000) {
    const old = m.flow.shift();
    m.buy -= old.buy; m.sell -= old.sell;
  }
  const usd = m[side], dir = buyerIsMaker ? "SELL" : "BUY";
  if (usd < (m.buy + m.sell) * CFG.dominance) return;
  if (usd >= CFG.observeUsd) study(s, m, dir, usd, price, now);
  if (usd < CFG.whaleUsd) return;
  const prev = m.last[dir];
  if (prev && now - prev.at < CFG.repeatMs) {
    if (now - prev.at < CFG.flowMs) prev.usd = Math.max(prev.usd, usd);
    return;
  }
  const event = m.last[dir] = { symbol: s, side: dir, usd, price, at: now, status: "يتابع" };
  state.whales.unshift(event);
  state.whales.length = Math.min(state.whales.length, 30);
  pending.push(event);
  log("حوت " + (buyerIsMaker ? "بيع " : "شراء ") + s);
}

// ===== مختبر الحيتان: ماذا حدث للسعر بعد كل حوت؟ =====
const HORIZONS = { r1: 60e3, r5: 5 * 60e3, r15: 15 * 60e3 };
const size = usd => usd < 1e5 ? "50-100 ألف" : usd < 25e4 ? "100-250 ألف" : "250 ألف+";

function study(s, m, side, usd, price, now) {
  const prev = m.seen[side];
  if (prev && now - prev.at < CFG.repeatMs) {
    if (now - prev.at < CFG.flowMs) prev.usd = Math.max(prev.usd, usd);
    return;
  }
  const q = m.quote && now - m.quote.at <= CFG.quoteStaleMs ? m.quote : null;
  const x = m.seen[side] = { symbol: s, side, usd, price, at: now,
    entryRef: q ? (side === "BUY" ? q.ask : q.bid) : price,
    entryHasQuote: !!q };
  state.studies.unshift(x);
  state.studies.length = Math.min(state.studies.length, CFG.studiesLimit);
}

function measure(now = Date.now()) {
  for (const x of state.studies) {
    for (const [key, ms] of Object.entries(HORIZONS)) {
      if (x[key] !== undefined || now - x.at < ms) continue;
      const m = market.get(x.symbol), onTime = now - x.at - ms <= 60e3;
      const q = m && m.quote;
      if (onTime && x.entryHasQuote && q && now - q.at <= CFG.quoteStaleMs) {
        const buying = x.side === "BUY";
        const entry = x.entryRef * (buying ? 1 + CFG.slippage : 1 - CFG.slippage);
        const exit = buying ? q.bid * (1 - CFG.slippage) : q.ask * (1 + CFG.slippage);
        const gross = (buying ? exit - entry : entry - exit) / entry;
        x[key] = gross - CFG.fee * (1 + exit / entry);
      } else if (!onTime) x[key] = null;
    }
  }
}
function summarize(list) {
  const out = { count: list.length };
  for (const key of Object.keys(HORIZONS)) {
    const v = list.map(x => x[key]).filter(Number.isFinite);
    out[key] = { n: v.length, avg: v.length ? v.reduce((a, b) => a + b, 0) / v.length : 0,
      win: v.length ? v.filter(y => y > 0).length / v.length : 0 };
  }
  return out;
}

// يرفض الحوت إذا كانت الحالات المشابهة خاسرة في المتوسط بعد 5 دقائق
function verdict(w) {
  const same = state.studies.filter(x => x.side === w.side && Number.isFinite(x.r5));
  let group = same.filter(x => x.symbol === w.symbol);
  if (group.length < CFG.minStudies) group = same.filter(x => size(x.usd) === size(w.usd));
  if (group.length < CFG.minStudies) return true;
  return summarize(group).r5.avg > 0;
}

function onQuote(s, bid, ask, now = Date.now()) {
  if (!(bid > 0 && ask >= bid)) return;
  const m = sym(s);
  m.quote = { bid, ask, at: now };
  // إذا وصل دفتر الأسعار بعد رصد الحالة مباشرة، ثبّت سعر دخول قابل للمقارنة.
  for (const x of state.studies) {
    if (x.symbol !== s || x.entryHasQuote || now < x.at || now - x.at > 5000) continue;
    x.entryRef = x.side === "BUY" ? ask : bid;
    x.entryHasQuote = true;
  }
  checkExit(s, now);
}

// الدخول باتجاه الحوت
function followWhales(now = Date.now()) {
  pending = pending.filter(w => {
    if (now - w.at > CFG.entryWindowMs) { w.status = "لم يدخل"; return false; }
    if (!verdict(w)) { w.status = "المختبر رفضه"; return false; }
    if (!fresh(w.symbol, now)) return true;
    const q = market.get(w.symbol).quote;
    const side = w.side === "BUY" ? "LONG" : "SHORT";
    const against = state.positions.find(p => p.symbol === w.symbol && p.side !== side);
    if (against) close(against, "حوت معاكس", now);
    const move = (w.side === "BUY" ? 1 : -1) * ((q.bid + q.ask) / 2 / w.price - 1);
    if (move > CFG.maxChase) { w.status = "فات السعر"; return false; }
    if (move < -CFG.maxAdverse) { w.status = "أُلغي: تحرك عكسي"; return false; }
    if (move < CFG.confirm) return true;
    if (!open(w.symbol, w.side === "BUY" ? "LONG" : "SHORT", now)) return true;
    w.status = "دخل صفقة";
    return false;
  });
}

function fresh(s, now) {
  const m = market.get(s);
  return !!(m && m.quote && now - m.quote.at <= CFG.quoteStaleMs && now - lastMessageAt <= CFG.feedStaleMs);
}

function unrealizedNet(now = Date.now()) {
  return state.positions.reduce((total, p) => {
    const q = market.get(p.symbol)?.quote;
    if (!q || now - q.at > CFG.quoteStaleMs) return total;
    const long = p.side === "LONG";
    const exit = fill(q, !long);
    const gross = (long ? exit - p.entry : p.entry - exit) * p.qty;
    const fees = (p.entry + exit) * p.qty * CFG.fee;
    return total + gross - fees;
  }, 0);
}

function equity(now = Date.now()) { return state.balance + unrealizedNet(now); }

function rollDay(now) {
  const day = new Intl.DateTimeFormat("en-CA", { timeZone: CFG.timezone, year: "numeric", month: "2-digit", day: "2-digit" }).format(new Date(now));
  if (state.day !== day) { state.day = day; state.dayStart = equity(now); state.dailyLocked = false; log("بدأ يوم تداول جديد بتوقيت السعودية"); }
}

// سعر التنفيذ: نشتري على ask ونبيع على bid، مع الانزلاق
function fill(q, buying) { return buying ? q.ask * (1 + CFG.slippage) : q.bid * (1 - CFG.slippage); }

// سعر السوق الذي يعطي صافي ربح أو خسارة محددة بالدولار بعد الرسوم والانزلاق
function triggerPrice(long, entry, qty, net) {
  const f = CFG.fee, k = CFG.slippage;
  return long ? (net / qty + entry * (1 + f)) / ((1 - f) * (1 - k))
    : (entry * (1 - f) - net / qty) / ((1 + f) * (1 + k));
}

function open(s, side, now = Date.now()) {
  rollDay(now);
  if (!state.running || state.dailyLocked || !fresh(s, now)) return false;
  if (state.positions.length >= CFG.maxPositions || state.positions.some(p => p.symbol === s)) return false;
  if ((state.cooldown[s] || 0) > now) return false;
  const currentEquity = equity(now);
  if (currentEquity <= state.dayStart - CFG.dailyLossUsd) {
    state.dailyLocked = true;
    log("تم تفعيل قفل الخسارة اليومية؛ لن تُفتح صفقات جديدة حتى يوم التداول السعودي التالي");
    save();
    return false;
  }
  const quote = market.get(s).quote;
  const spread = (quote.ask - quote.bid) / ((quote.ask + quote.bid) / 2);
  if (!Number.isFinite(spread) || spread > CFG.maxSpread) return false;
  // الحجم ثابت حتى تبقى الرسوم أصغر من مبلغ الوقف
  const used = state.positions.reduce((x, p) => x + (p.margin ?? p.notional), 0);
  const margin = Math.min(CFG.marginUsd, state.balance / CFG.maxPositions, state.balance - used);
  if (margin < 25) return false;
  const leverage = CFG.leverage[Math.min(state.positions.length, CFG.leverage.length - 1)];
  const notional = margin * leverage;
  const long = side === "LONG", entry = fill(quote, long), qty = notional / entry;
  state.positions.push({
    symbol: s, side, entry, margin, leverage, notional, qty,
    sl: triggerPrice(long, entry, qty, -CFG.stopUsd),
    tp: triggerPrice(long, entry, qty, CFG.targetUsd),
    openedAt: new Date(now).toISOString()
  });
  log("فتح ورقي " + side + " " + s);
  save();
  return true;
}

function close(p, reason, now) {
  const quote = market.get(p.symbol)?.quote;
  if (!quote || now - quote.at > CFG.quoteStaleMs) {
    p.exitPending = true;
    p.exitPendingReason = reason;
    log("تعذر إغلاق " + p.symbol + " لقدم السعر؛ الصفقة معلّقة حتى وصول سعر حديث");
    save();
    return false;
  }
  rollDay(now);
  const long = p.side === "LONG", exit = fill(quote, !long);
  const gross = (long ? exit - p.entry : p.entry - exit) * p.qty;
  const fees = (p.entry + exit) * p.qty * CFG.fee;
  const pnl = gross - fees;
  state.balance += pnl;
  state.positions.splice(state.positions.indexOf(p), 1);
  state.history.unshift({ ...p, exit, fees, pnl, reason, closedAt: new Date(now).toISOString() });
  state.history.length = Math.min(state.history.length, CFG.historyLimit);
  if (pnl < 0) state.cooldown[p.symbol] = now + CFG.cooldownMs;
  log("إغلاق " + p.symbol + " " + reason + " | " + pnl.toFixed(3) + "$");
  save();
  return true;
}

function checkExit(s, now) {
  const p = state.positions.find(x => x.symbol === s);
  if (!p) return;
  const q = market.get(s).quote;
  if (!q || now - q.at > CFG.quoteStaleMs) return;
  if (p.exitPending) return close(p, p.exitPendingReason || "إغلاق معلّق", now);
  const long = p.side === "LONG", px = long ? q.bid : q.ask;
  if (long ? px <= p.sl : px >= p.sl) return close(p, "SL", now);
  if (long ? px >= p.tp : px <= p.tp) return close(p, "TP", now);
}
function expire(now = Date.now()) {
  for (const p of [...state.positions]) {
    if (now - Date.parse(p.openedAt) < CFG.maxHoldMs) continue;
    if (fresh(p.symbol, now)) close(p, "انتهى الوقت", now);
    else if (!p.exitPending) {
      p.exitPending = true;
      p.exitPendingReason = "انتهى الوقت؛ بانتظار سعر حديث";
      log("انتهت مدة الصفقة " + p.symbol + " لكن السعر غير حديث؛ لم يتم اختلاق سعر إغلاق");
      save();
    }
  }
}

// العملات التي نتابع أسعارها: الأساسية + عملات الحيتان + المفتوحة
function wanted(now = Date.now()) {
  return [...new Set([
    ...state.whales.filter(w => now - w.at < CFG.followMs).map(w => w.symbol),
    ...state.positions.map(p => p.symbol),
    ...state.studies.filter(x => now - x.at < 17 * 60e3).map(x => x.symbol)
  ])];
}

let subscribed = new Set(), sending = false;

// دفعات من 100 مع فاصل، حتى لا نتجاوز حد رسائل Binance
function syncSubscriptions() {
  if (sending || !ws || ws.readyState !== WebSocket.OPEN) return;
  const quoted = wanted();
  const next = new Set([
    ...[...new Set([...radar, ...quoted, ...state.studies.filter(x => Date.now() - x.at < 17 * 60e3).map(x => x.symbol)])].map(s => s.toLowerCase() + "@aggTrade"),
    ...quoted.map(s => s.toLowerCase() + "@bookTicker")
  ]);
  let method = "SUBSCRIBE", params = [...next].filter(x => !subscribed.has(x)).slice(0, 100);
  if (!params.length) { method = "UNSUBSCRIBE"; params = [...subscribed].filter(x => !next.has(x)).slice(0, 100); }
  if (!params.length) return;
  ws.send(JSON.stringify({ method, params, id: msgId++ }));
  for (const x of params) method === "SUBSCRIBE" ? subscribed.add(x) : subscribed.delete(x);
  sending = true;
  setTimeout(() => { sending = false; syncSubscriptions(); }, 400);
}

function connect() {
  const socket = new WebSocket(CFG.ws);
  ws = socket;
  socket.onopen = () => { socketOpenedAt = Date.now(); lastMessageAt = socketOpenedAt; reconnectDelay = 5000; subscribed = new Set(); resetData(); syncSubscriptions(); log("متصل ببيانات Binance العامة (قراءة فقط)"); };
  socket.onmessage = ev => {
    try {
      const packet = JSON.parse(ev.data);
      if (packet && packet.code && packet.msg) { log("رفض اشتراك Binance: " + packet.msg); return; }
      const d = packet.data;
      if (!d || !d.s) return;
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
    const delay = reconnectDelay;
    reconnectDelay = Math.min(reconnectDelay * 2, 60000);
    setTimeout(connect, delay);
  };
}

async function discover() {
  try {
    const r = await fetch(CFG.rest + "/api/v3/ticker/24hr", { signal: AbortSignal.timeout(10000) });
    if (!r.ok) throw new Error("HTTP " + r.status);
    radar = (await r.json())
      .filter(x => /^[A-Z0-9]+USDT$/.test(x.symbol) && !CFG.exclude.includes(x.symbol))
      .filter(x => +x.quoteVolume >= CFG.minVolume && +x.lowPrice > 0 && x.highPrice / x.lowPrice - 1 >= CFG.minRange)
      .sort((a, b) => +b.quoteVolume - +a.quoteVolume)
      .slice(0, CFG.radarSize).map(x => x.symbol);
    syncSubscriptions();
  } catch (e) { log("تعذر مسح السوق: " + e.message); setTimeout(discover, 30e3); }
}

function tick() {
  // إغلاق الاتصال الصامت لإعادة فتحه
  if (ws && ws.readyState === WebSocket.OPEN && Date.now() - Math.max(lastMessageAt, socketOpenedAt) > 30e3) {
    log("لا تصل بيانات من Binance منذ 30 ثانية؛ إعادة الاتصال");
    ws.close();
  }
  measure();
  expire();
  followWhales();
  syncSubscriptions();
}

function snapshot() {
  const now = Date.now(), wins = state.history.filter(t => t.pnl > 0).length;
  return {
    running: state.running, balance: state.balance, equity: equity(now), unrealized: unrealizedNet(now),
    dayStart: state.dayStart, dailyLocked: !!state.dailyLocked || equity(now) <= state.dayStart - CFG.dailyLossUsd,
    dayPnl: equity(now) - state.dayStart,
    dailyDrawdown: state.dayStart > 0 ? (equity(now) / state.dayStart - 1) * 100 : 0,
    initialBalance: state.initialBalance ?? CFG.initialBalance,
    feed: now - lastMessageAt <= CFG.feedStaleMs,
    closed: state.history.length,
    winRate: state.history.length ? wins / state.history.length * 100 : 0,
    fees: state.history.reduce((a, t) => a + t.fees, 0),
    markets: wanted().map(s => {
      const q = market.get(s)?.quote;
      return { symbol: s, price: q ? (q.bid + q.ask) / 2 : null };
    }),
    lab: {
      ...summarize(state.studies),
      groups: ["BUY", "SELL"].flatMap(side => ["50-100 ألف", "100-250 ألف", "250 ألف+"].map(z =>
        ({ side, size: z, ...summarize(state.studies.filter(x => x.side === side && size(x.usd) === z)) }))).filter(g => g.count),
      recent: state.studies.slice(0, 15)
    },
    whales: state.whales, whaleUsd: CFG.whaleUsd, radar: radar.length,
    positions: state.positions.map(p => {
      const q = market.get(p.symbol)?.quote, long = p.side === "LONG";
      const now = q ? (long ? q.bid : q.ask) : p.entry;
      const gross = (long ? now - p.entry : p.entry - now) * p.qty;
      const fees = (p.entry + now) * p.qty * CFG.fee;
      return { ...p, pnl: gross - fees, stale: !q || Date.now() - q.at > CFG.quoteStaleMs };
    }), history: state.history.slice(0, 20), logs: state.logs.slice(0, 15)
  };
}

const HTML = `<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><meta name="theme-color" content="#07090f"><title>Whale Radar</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{background:#07090f;color:#fff;font:15px/1.5 system-ui,-apple-system,Tahoma,sans-serif;padding:18px 16px 110px}
main{max-width:520px;margin:auto}
.n{direction:ltr;unicode-bidi:isolate;display:inline-block;font-variant-numeric:tabular-nums}
.f{display:flex;align-items:center;justify-content:space-between;gap:10px}
.m{color:#7d869c;font-size:12px}.g{color:#2ee6a6}.r{color:#ff5c7a}
.pill{font-size:12px;padding:5px 12px;border-radius:99px;background:#2e1420;color:#ff5c7a}.pill.on{background:#0f2a22;color:#2ee6a6}
.hero{margin-top:16px;border-radius:26px;padding:20px 20px 0;overflow:hidden;background:linear-gradient(160deg,#1b2a5e,#0f1530 60%,#0b1020);border:1px solid #2a3666}
.big{display:block;width:fit-content;font-size:44px;font-weight:800;letter-spacing:-1.5px}
svg{display:block;width:calc(100% + 40px);margin:8px -20px 0;height:80px}
.h{margin:22px 4px 10px;font-weight:700}
.box{background:#10141f;border-radius:22px;padding:2px 14px}
.row{padding:13px 0;border-bottom:1px solid #1c2232}.row:last-child{border:0}
.ic{width:40px;height:40px;border-radius:14px;display:grid;place-items:center;font-weight:800;flex:none}
.tag{font-size:11px;padding:2px 9px;border-radius:8px;display:inline-block}.tag.g{background:#0f2a22}.tag.r{background:#2e1420}
.empty{padding:22px 0;text-align:center;color:#7d869c;font-size:13px}
.stats{display:grid;grid-template-columns:1fr 1fr 1fr;text-align:center;padding:14px 0}.stats b{display:block;font-size:18px}
button,input,.btn{font:inherit;width:100%;border-radius:14px;border:1px solid #252d44;background:#151a29;color:#fff;padding:13px;margin-top:10px;text-align:center;text-decoration:none;display:block}
button{font-weight:700}.primary{background:#5b9dff;border-color:#5b9dff;color:#05122b}.danger{color:#ff5c7a}
nav{position:fixed;bottom:14px;left:16px;right:16px;max-width:520px;margin:auto;background:#151a29f2;border:1px solid #252d44;border-radius:22px;display:flex;padding:6px}
nav button{margin:0;border:0;background:none;color:#7d869c;font-size:12px;padding:10px 0}nav button.sel{color:#5b9dff}
.page{display:none}.page.sel{display:block}
</style></head><body><main>
<div class="f"><div><div class="m">تداول ورقي</div><h2>Whale Radar V12 🐋</h2></div><span id="feed" class="pill">جارٍ الاتصال</span></div>

<div class="page sel" id="home">
 <div class="hero"><div class="m">الرصيد المحقق</div><div class="big n" id="bal">—</div><div id="diff" class="m"></div><div class="m" id="equityLine">حقوق الحساب: —</div>
  <svg viewBox="0 0 344 80" preserveAspectRatio="none"><polygon id="area" fill="#2ee6a6" opacity=".14"/><polyline id="line" fill="none" stroke="#2ee6a6" stroke-width="2.5" vector-effect="non-scaling-stroke"/></svg></div>
 <div class="h f"><span>آخر الحيتان</span><span class="m" id="min"></span></div><div class="box" id="latest"></div>
 <div class="h">الصفقات المفتوحة</div><div class="box" id="open"></div>
</div>

<div class="page" id="whalesPage">
 <div class="h f"><span>رادار الحيتان</span><span class="m" id="radar"></span></div><div class="box" id="whales"></div>
</div>

<div class="page" id="lab">
 <div class="h f"><span>🧪 مختبر الحيتان</span><span class="m" id="labCount"></span></div>
 <div class="box stats"><div><b id="l1" class="n">—</b><span class="m">بعد دقيقة</span></div><div><b id="l5" class="n">—</b><span class="m">بعد 5 دقائق</span></div><div><b id="l15" class="n">—</b><span class="m">بعد 15 دقيقة</span></div></div>
 <div class="m" style="margin:8px 4px">متوسط حركة السعر مع اتجاه الحوت بعد خصم الرسوم والانزلاق. الأحكام تبدأ بعد 30 حالة.</div>
 <div class="h">حسب النوع (بعد 5 دقائق)</div><div class="box" id="groups"></div>
 <div class="h">آخر الحالات</div><div class="box" id="studies"></div>
 <a class="btn" href="/api/lab.csv">تحميل بيانات المختبر</a>
</div>

<div class="page" id="trades">
 <div class="h">الأداء</div><div class="box stats"><div><b id="closed">0</b><span class="m">صفقة</span></div><div><b id="win" class="n">0%</b><span class="m">نسبة الفوز</span></div><div><b id="fees" class="n">$0</b><span class="m">رسوم</span></div></div>
 <div class="h">آخر الصفقات المغلقة</div><div class="box" id="history"></div>
 <a class="btn" href="/api/trades.csv">تحميل السجل CSV</a>
</div>

<div class="page" id="settings">
 <div class="h">التحكم</div><button id="toggle" class="primary">إيقاف</button><button id="kill" class="danger">طوارئ: إغلاق الكل</button>
 <div class="h">الرصيد الورقي</div><input id="amount" type="number" inputmode="decimal" placeholder="المبلغ بالدولار"><button id="set">تعيين الرصيد</button>
 <div class="h">السجل</div><div class="box" id="logs"></div>
</div>
</main>
<nav><button data-p="home" class="sel">الرئيسية</button><button data-p="whalesPage">الحيتان</button><button data-p="lab">المختبر</button><button data-p="trades">الصفقات</button><button data-p="settings">الإعدادات</button></nav>
<script>
const $=id=>document.getElementById(id);
const el=(tag,cls,text)=>{const e=document.createElement(tag);if(cls)e.className=cls;if(text!==undefined)e.textContent=text;return e};
const usd=(n,d=2)=>(n<0?"-$":"$")+Math.abs(n).toLocaleString("en-US",{minimumFractionDigits:d,maximumFractionDigits:d});
const signed=n=>(n>0?"+":"")+usd(n);
const colors=["#f7931a","#9945ff","#627eea","#14b8a6","#ec4899","#0ea5e9"];
function fill(id,items,empty){$(id).replaceChildren(...(items.length?items:[el("div","empty",empty)]))}
function row(symbol,sub,value,cls,tag){
 const coin=symbol.replace("USDT",""),r=el("div","row f"),left=el("div","f"),ic=el("div","ic",coin[0]),mid=el("div");
 ic.style.background=colors[[...coin].reduce((a,c)=>a+c.charCodeAt(0),0)%colors.length];
 mid.append(el("b","",coin),el("div","m",sub));left.append(ic,mid);
 const end=el("div");end.style.textAlign="left";end.append(el("b","n "+cls,value));
 if(tag){const w=el("div");w.append(el("span","tag "+cls,tag));end.append(w)}
 r.append(left,end);return r}
const whale=w=>row(w.symbol,new Date(w.at).toLocaleTimeString("en-GB").slice(0,5)+" • "+w.status,usd(w.usd,0),w.side==="BUY"?"g":"r",w.side==="BUY"?"شراء":"بيع");
document.querySelectorAll("nav button").forEach(b=>b.onclick=()=>{
 document.querySelectorAll("nav button,.page").forEach(x=>x.classList.remove("sel"));
 b.classList.add("sel");$(b.dataset.p).classList.add("sel");scrollTo(0,0)});
let token="";
async function act(path,body){
 if(!token)token=prompt("أدخل كلمة سر التحكم (ADMIN_TOKEN)")||"";
 if(!token)return false;
 const r=await fetch("/api/"+path,{method:"POST",headers:{"x-admin-token":encodeURIComponent(token)},body:body?JSON.stringify(body):undefined});
 const d=await r.json().catch(()=>({}));
 if(r.status===401){token="";alert("كلمة السر غير صحيحة، أو لم تضف ADMIN_TOKEN في Render")}
 else if(!r.ok)alert(d.error||"تعذر التنفيذ");
 refresh();return r.ok}
$("toggle").onclick=()=>act("toggle");
$("kill").onclick=async()=>{if(!confirm("إيقاف التداول ومحاولة إغلاق كل الصفقات الورقية؟ إذا لم يتوفر سعر حديث ستبقى الصفقة معلّقة دون اختلاق سعر."))return;await act("kill")};
$("set").onclick=async()=>{const amount=Number($("amount").value);
 if(!(amount>=20&&amount<=1000000))return alert("اكتب مبلغاً من 20 إلى 1,000,000");
 if(confirm("سيُمسح سجل الصفقات ويبدأ برصيد "+usd(amount)+". متابعة؟")&&await act("balance",{amount}))$("amount").value=""};
function chart(balance,history){
 const v=[balance];for(const t of history)v.unshift(v[0]-t.pnl);
 if(v.length<2)v.push(v[0]);
 const lo=Math.min(...v),span=Math.max(...v)-lo;
 const p=v.map((y,i)=>(i/(v.length-1)*344).toFixed(1)+","+(span?72-(y-lo)/span*62:55).toFixed(1)).join(" ");
 $("line").setAttribute("points",p);$("area").setAttribute("points","0,80 "+p+" 344,80")}
async function refresh(){try{
 const d=await(await fetch("/api/state")).json();
 $("feed").textContent=d.feed?(d.running?"● مباشر":"● متوقف"):"● لا توجد بيانات";$("feed").className="pill"+(d.feed&&d.running?" on":"");
 const diff=d.balance-d.initialBalance;
 $("bal").textContent=usd(d.balance);
 $("diff").textContent=signed(diff)+" منذ البداية";$("diff").className="m n "+(diff>0?"g":diff<0?"r":"");
 chart(d.balance,d.history);
 $("equityLine").textContent="حقوق الحساب: "+usd(d.equity)+" • اليوم "+signed(d.dayPnl)+(d.dailyLocked?" • 🔒 مقفول لبلوغ الحد اليومي":"");
 for(const [id,a] of [["line","stroke"],["area","fill"]])$(id).setAttribute(a,diff<0?"#ff5c7a":"#2ee6a6");
 $("min").textContent=usd(d.whaleUsd,0)+" خلال دقيقة";$("radar").textContent="يراقب "+d.radar+" عملة";
 const none="بانتظار تدفق "+usd(d.whaleUsd,0)+" خلال دقيقة";
 fill("latest",d.whales.slice(0,3).map(whale),none);fill("whales",d.whales.map(whale),none);
 fill("open",d.positions.map(p=>row(p.symbol,(p.side==="LONG"?"شراء":"بيع")+(p.leverage?" "+p.leverage+"x":"")+" • دخول "+Number(p.entry.toPrecision(6))+(p.exitPending?" • بانتظار سعر حديث":""),signed(p.pnl),p.pnl>0?"g":p.pnl<0?"r":"")),"لا توجد صفقات مفتوحة");
 const L=d.lab,pct=v=>(v>0?"+":"")+(v*100).toFixed(2)+"%";
 $("labCount").textContent=L.count+" حالة";
 for(const k of ["r1","r5","r15"]){const e=$("l"+k.slice(1));e.textContent=L[k].n?pct(L[k].avg):"—";e.className="n "+(!L[k].n?"":L[k].avg>0?"g":"r")}
 fill("groups",L.groups.map(g=>{const x=g.r5,r=el("div","row f"),a=el("div"),v=el("b","n "+(!x.n?"":x.avg>0?"g":"r"),x.n?pct(x.avg):"—");
  a.append(el("b","",(g.side==="BUY"?"شراء ":"بيع ")+g.size),el("div","m",x.n+" حالة • ربح "+Math.round(x.win*100)+"%"+(x.n<30?" • عينة قليلة":"")));r.append(a,v);return r}),"لم يُرصد شيء بعد");
 fill("studies",L.recent.map(x=>row(x.symbol,usd(x.usd,0)+" "+(x.side==="BUY"?"شراء":"بيع"),Number.isFinite(x.r5)?pct(x.r5):x.r5===null?"فات":"يقيس",Number.isFinite(x.r5)?(x.r5>0?"g":"r"):"")),"بانتظار أول حوت من 50,000$");
 $("closed").textContent=d.closed;$("win").textContent=d.winRate.toFixed(0)+"%";$("fees").textContent=usd(d.fees);
 fill("history",d.history.map(t=>row(t.symbol,(t.side==="LONG"?"شراء":"بيع")+" • "+t.reason,signed(t.pnl),t.pnl>0?"g":"r")),"لا توجد صفقات بعد");
 fill("logs",d.logs.map(l=>el("div","row m",l.msg)),"—");
 $("toggle").textContent=d.running?"إيقاف التداول":"تشغيل التداول";
}catch(e){$("feed").textContent="● تعذر الاتصال";$("feed").className="pill"}}
refresh();setInterval(refresh,3000);
</script></body></html>`;

function authorized(req) {
  if (!CFG.token) return false;
  const supplied = String(req.headers["x-admin-token"] || "");
  const expected = encodeURIComponent(CFG.token);
  const a = Buffer.from(supplied), b = Buffer.from(expected);
  return a.length === b.length && require("crypto").timingSafeEqual(a, b);
}

function handler(req, res) {
  const p = req.url.split("?")[0];
  const send = (code, type, body) => { res.writeHead(code, {
    "Content-Type": type + "; charset=utf-8", "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer"
  }); res.end(body); };
  const json = (code, o) => send(code, "application/json", JSON.stringify(o));
  if (req.method === "GET" && p === "/") return send(200, "text/html", HTML);
  if (req.method === "GET" && p === "/health") return json(200, { ok: true, feed: Date.now() - lastMessageAt <= CFG.feedStaleMs });
  if (req.method === "GET" && p === "/api/state") return json(200, snapshot());
  if (req.method === "GET" && p === "/api/trades.csv") {
    const cols = ["symbol","side","entry","exit","notional","fees","pnl","reason","openedAt","closedAt"];
    return send(200, "text/csv", "\uFEFF" + [cols.join(","), ...state.history.map(t => cols.map(c => t[c]).join(","))].join("\n"));
  }
  if (req.method === "GET" && p === "/api/lab.csv") {
    const cols = ["symbol","side","usd","price","at","r1","r5","r15"];
    return send(200, "text/csv", "\uFEFF" + [cols.join(","), ...state.studies.map(x => cols.map(c => c === "at" ? new Date(x.at).toISOString() : x[c] ?? "").join(","))].join("\n"));
  }
  if (req.method === "POST" && (p === "/api/toggle" || p === "/api/kill")) {
    if (!authorized(req)) return json(401, { ok: false });
    if (p === "/api/toggle") state.running = !state.running;
    else {
      state.running = false;
      const now = Date.now();
      for (const x of [...state.positions]) close(x, "KILL", now);
    }
    save();
    return json(200, { ok: true, running: state.running, stillOpen: state.positions.map(p => ({ symbol: p.symbol, reason: p.exitPendingReason || "لا يتوفر سعر حديث" })) });
  }
  if (req.method === "POST" && p === "/api/balance") {
    if (!authorized(req)) return json(401, { ok: false });
    let body = "";
    req.on("data", c => { body += c; if (body.length > 1000) req.destroy(); });
    req.on("end", () => {
      let amount;
      try { amount = Number(JSON.parse(body).amount); } catch {}
      if (!(amount >= 20 && amount <= 1e6)) return json(400, { ok: false, error: "المبلغ من 20 إلى 1,000,000" });
      if (state.positions.length) return json(409, { ok: false, error: "أغلق الصفقات المفتوحة أولاً (زر طوارئ)" });
      Object.assign(state, { balance: amount, initialBalance: amount, dayStart: amount, history: [], cooldown: {}, dailyLocked: false });
      log("تم تعيين الرصيد الورقي " + amount + "$");
      save();
      json(200, { ok: true });
    });
    return;
  }
  json(404, { ok: false });
}

if (require.main === module) {
  // هذا الإصدار لا يحتوي على أي endpoint لإرسال أوامر تداول إلى Binance.
  if (typeof WebSocket === "undefined") { console.error("يحتاج Node.js 22 أو أحدث"); process.exit(1); }
  load();
  http.createServer(handler).listen(CFG.port, "0.0.0.0", () => log("V12 يعمل على المنفذ " + CFG.port));
  connect();
  discover();
  setInterval(tick, 1000);
  setInterval(save, 60e3);
  setInterval(discover, 5 * 60e3);
  process.on("SIGTERM", () => { save(); process.exit(0); });
}

module.exports = { triggerPrice, CFG, state, market, onTrade, onQuote, followWhales, expire, measure, verdict, wanted, open, close, checkExit, equity, unrealizedNet, handler, setFeed: t => { lastMessageAt = t; } };
