// WHALE RADAR V14 — تداول ورقي فقط، لا يرسل أوامر إلى Binance
// يحتاج Node.js 22+ (لوجود WebSocket المدمج). بدون مكتبات خارجية.
// ADMIN_TOKEN: كلمة سر أزرار التحكم (بدونها الأزرار معطلة).
"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");
const zlib = require("zlib");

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

// ===== الإعدادات القابلة للتغيير من التطبيق: [أقل، أعلى] =====
const LIMITS = { stopUsd: [0.5, 1000], targetUsd: [0.5, 3000], marginUsd: [25, 10000], leverage1: [1, 10], leverage2: [1, 10],
  maxPositions: [1, 5], dailyLossUsd: [1, 100000], whaleUsd: [50000, 10000000], dominancePct: [55, 95], holdMin: [1, 240] };

function currentSettings() {
  return { stopUsd: CFG.stopUsd, targetUsd: CFG.targetUsd, marginUsd: CFG.marginUsd, leverage1: CFG.leverage[0], leverage2: CFG.leverage[1],
    maxPositions: CFG.maxPositions, dailyLossUsd: CFG.dailyLossUsd, whaleUsd: CFG.whaleUsd,
    dominancePct: Math.round(CFG.dominance * 100), holdMin: CFG.maxHoldMs / 60e3 };
}

// يرجع نص الخطأ، أو فارغاً إذا طُبقت الإعدادات
function applySettings(input) {
  const x = currentSettings();
  for (const [key, [lo, hi]] of Object.entries(LIMITS)) {
    if (input?.[key] === undefined) continue;
    const n = Number(input[key]);
    if (!(n >= lo && n <= hi)) return "قيمة غير مقبولة (" + key + "): من " + lo + " إلى " + hi;
    x[key] = n;
  }
  if (!Number.isInteger(x.maxPositions)) return "عدد الصفقات لازم يكون صحيحاً";
  const biggest = x.marginUsd * Math.max(x.leverage1, x.leverage2);
  if (x.stopUsd < biggest * 0.005) return "الوقف ضيق جداً على هذا الحجم: أقل وقف " + (biggest * 0.005).toFixed(2) + "$";
  Object.assign(CFG, { stopUsd: x.stopUsd, targetUsd: x.targetUsd, marginUsd: x.marginUsd, leverage: [x.leverage1, x.leverage2],
    maxPositions: x.maxPositions, dailyLossUsd: x.dailyLossUsd, whaleUsd: x.whaleUsd, dominance: x.dominancePct / 100, maxHoldMs: x.holdMin * 60e3 });
  state.settings = x;
  return "";
}

// ===== قاعدة بيانات دائمة (Upstash Redis) وتنبيهات Telegram — اختيارية =====
const DB = { url: process.env.UPSTASH_REDIS_REST_URL || "", token: process.env.UPSTASH_REDIS_REST_TOKEN || "", ok: false, timer: null };
const TG = { token: process.env.TELEGRAM_BOT_TOKEN || "", chat: process.env.TELEGRAM_CHAT_ID || "" };

async function redis(command) {
  const r = await fetch(DB.url, { method: "POST", headers: { Authorization: "Bearer " + DB.token },
    body: JSON.stringify(command), signal: AbortSignal.timeout(10000) });
  const d = await r.json();
  if (!r.ok || d.error) throw new Error(d.error || "HTTP " + r.status);
  return d.result;
}

async function loadRemote() {
  if (!DB.url) return;
  for (let i = 0; i < 3; i++) {
    try {
      const data = await redis(["GET", "whale-state"]);
      if (data) Object.assign(state, JSON.parse(zlib.gunzipSync(Buffer.from(data, "base64"))));
      DB.ok = true;
      return log("قاعدة البيانات متصلة");
    } catch (e) { console.error("db load:", e.message); }
  }
  // لا نكتب فوق قاعدة لم نستطع قراءتها
  log("تعذر قراءة قاعدة البيانات: لن يتم الحفظ فيها حتى إعادة التشغيل");
}

async function saveRemote() {
  clearTimeout(DB.timer); DB.timer = null;
  if (!DB.ok) return;
  try { await redis(["SET", "whale-state", zlib.gzipSync(JSON.stringify(state)).toString("base64")]); }
  catch (e) { console.error("db save:", e.message); }
}

function saveRemoteSoon() {
  if (DB.ok && !DB.timer) DB.timer = setTimeout(saveRemote, 10e3);
}

function notify(text) {
  if (!TG.token || !TG.chat) return;
  fetch("https://api.telegram.org/bot" + TG.token + "/sendMessage", { method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ chat_id: TG.chat, text: "🐋 " + text }), signal: AbortSignal.timeout(10000) })
    .then(r => { if (!r.ok) console.error("telegram: HTTP " + r.status); })
    .catch(e => console.error("telegram:", e.message));
}

// ===== سبب الدخول ودرجته (للتعلم فقط، لا تمنع الدخول) =====
function reasonFor(w, q, now) {
  const m = market.get(w.symbol), dir = w.side === "BUY" ? 1 : -1;
  const old = (m.mins || []).find(x => x[0] >= Math.floor(now / 60e3) - 15);
  const enough = old && Math.floor(now / 60e3) - old[0] >= 5;
  const trend = enough ? (dir * (m.px / old[1] - 1) > 0 ? "مع" : "عكس") : "غير معروف";
  const dominance = w.dom ?? CFG.dominance;
  const score = Math.round(Math.min(40, 20 * w.usd / CFG.whaleUsd)
    + Math.max(0, Math.min(30, (dominance - 0.55) / 0.45 * 30))
    + (trend === "مع" ? 30 : trend === "عكس" ? 0 : 15));
  return { score, usd: Math.round(w.usd), dominance: Math.round(dominance * 100), trend,
    spreadPct: +((q.ask - q.bid) / q.bid * 100).toFixed(3) };
}

function learning() {
  const rows = [["درجة 70 وأعلى", t => t.why.score >= 70], ["درجة 50 إلى 69", t => t.why.score >= 50 && t.why.score < 70],
    ["درجة أقل من 50", t => t.why.score < 50], ["مع اتجاه 15 دقيقة", t => t.why.trend === "مع"], ["عكس اتجاه 15 دقيقة", t => t.why.trend === "عكس"]];
  const known = state.history.filter(t => t.why);
  return rows.map(([name, test]) => {
    const l = known.filter(test);
    return { name, count: l.length, win: l.length ? l.filter(t => t.pnl > 0).length / l.length : 0, pnl: l.reduce((a, t) => a + t.pnl, 0) };
  });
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
  // سعر لكل دقيقة لآخر 16 دقيقة (لمعرفة الاتجاه)
  const minute = Math.floor(now / 60e3);
  m.mins = m.mins || [];
  if (!m.mins.length || m.mins[m.mins.length - 1][0] !== minute) m.mins.push([minute, price]);
  while (m.mins[0][0] < minute - 15) m.mins.shift();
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
  const event = m.last[dir] = { symbol: s, side: dir, usd, price, at: now, dom: usd / (m.buy + m.sell), status: "يتابع" };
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
    if (!open(w.symbol, w.side === "BUY" ? "LONG" : "SHORT", now, reasonFor(w, q, now))) return true;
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

function open(s, side, now = Date.now(), why) {
  rollDay(now);
  if (!state.running || state.dailyLocked || !fresh(s, now)) return false;
  if (state.positions.length >= CFG.maxPositions || state.positions.some(p => p.symbol === s)) return false;
  if ((state.cooldown[s] || 0) > now) return false;
  const currentEquity = equity(now);
  if (currentEquity <= state.dayStart - CFG.dailyLossUsd) {
    state.dailyLocked = true;
    notify("تم قفل التداول: بلغت حد الخسارة اليومي");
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
    symbol: s, side, entry, margin, leverage, notional, qty, why,
    sl: triggerPrice(long, entry, qty, -CFG.stopUsd),
    tp: triggerPrice(long, entry, qty, CFG.targetUsd),
    openedAt: new Date(now).toISOString()
  });
  log("فتح ورقي " + side + " " + s);
  notify("فتح ورقي " + (side === "LONG" ? "شراء " : "بيع ") + s + " | " + leverage + "x" + (why ? " | الدرجة " + why.score : ""));
  save(); saveRemoteSoon();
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
  notify("إغلاق " + p.symbol + " (" + reason + ") " + (pnl > 0 ? "+" : "") + pnl.toFixed(2) + "$ | الرصيد " + state.balance.toFixed(2) + "$");
  save(); saveRemoteSoon();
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
    settings: currentSettings(), learn: learning(), db: DB.ok, telegram: !!(TG.token && TG.chat),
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
body{background:#07090f;color:#fff;font:15px/1.5 system-ui,-apple-system,Tahoma,sans-serif;padding:calc(18px + env(safe-area-inset-top)) 16px 110px}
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
<div class="f"><div><div class="m">تداول ورقي</div><h2>Whale Radar V14 🐋</h2></div><span id="feed" class="pill">جارٍ الاتصال</span></div>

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
 <div class="h">التعلم: أي الشروط تربح؟</div><div class="box" id="learn"></div>
 <div class="h">آخر الصفقات المغلقة</div><div class="box" id="history"></div>
 <a class="btn" href="/api/trades.csv">تحميل السجل CSV</a>
</div>

<div class="page" id="settings">
 <div class="h">أرقام البوت</div><div class="box" id="form"></div><button id="saveSettings" class="primary">حفظ الإعدادات</button>
 <div class="h">الاتصالات</div><div class="box" id="links"></div>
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
async function act(path,body){
 const r=await fetch("/api/"+path,{method:"POST",body:body?JSON.stringify(body):undefined});
 const d=await r.json().catch(()=>({}));
 if(r.status===401)alert("أضف ADMIN_TOKEN في Render، ثم سجّل الدخول من جديد");
 else if(!r.ok)alert(d.error||"تعذر التنفيذ");
 refresh();return r.ok}
const FIELDS=[["stopUsd","وقف الخسارة $"],["targetUsd","هدف الربح $"],["marginUsd","مبلغ الصفقة $"],["leverage1","رافعة الصفقة الأولى"],["leverage2","رافعة بقية الصفقات"],["maxPositions","أقصى صفقات مفتوحة"],["dailyLossUsd","حد الخسارة اليومي $"],["whaleUsd","حد الحوت $"],["dominancePct","نسبة سيطرة الحوت %"],["holdMin","أقصى مدة للصفقة (دقيقة)"]];
let formReady=false;
function buildForm(values){
 if(formReady)return;formReady=true;
 $("form").replaceChildren(...FIELDS.map(([k,label])=>{const r=el("div","row f"),i=el("input");i.id="s_"+k;i.type="number";i.inputMode="decimal";i.value=values[k];i.style.cssText="width:120px;margin:0;padding:8px";r.append(el("div","",label),i);return r}))}
$("saveSettings").onclick=async()=>{const body={};for(const [k] of FIELDS){const v=$("s_"+k).value;if(v!=="")body[k]=Number(v)}
 if(await act("settings",body)){formReady=false;alert("تم الحفظ");refresh()}};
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
 const res=await fetch("/api/state");if(res.status===401)return location.reload();
 const d=await res.json();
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
 buildForm(d.settings);
 fill("links",[["قاعدة البيانات",d.db],["تنبيهات Telegram",d.telegram]].map(([n,on])=>{const r=el("div","row f");r.append(el("div","",n),el("b",on?"g":"m",on?"متصلة":"غير مفعلة"));return r}),"");
 fill("learn",d.learn.filter(x=>x.count).map(x=>{const r=el("div","row f"),a=el("div");a.append(el("b","",x.name),el("div","m",x.count+" صفقة • ربح "+Math.round(x.win*100)+"%"+(x.count<30?" • عينة قليلة":"")));r.append(a,el("b","n "+(x.pnl>0?"g":"r"),signed(x.pnl)));return r}),"تظهر بعد أول صفقة مغلقة");
 $("toggle").textContent=d.running?"إيقاف التداول":"تشغيل التداول";
}catch(e){$("feed").textContent="● تعذر الاتصال";$("feed").className="pill"}}
refresh();setInterval(refresh,3000);
</script></body></html>`;

// ===== التطبيق الخاص: أيقونة وتسجيل دخول =====
const ICON = Buffer.from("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", "base64");
const MANIFEST = JSON.stringify({ name: "Whale Radar", short_name: "Whale", start_url: "/", display: "standalone",
  background_color: "#07090f", theme_color: "#07090f", icons: [{ src: "/icon.png", sizes: "192x192", type: "image/png" }] });
const HEAD = `<link rel="manifest" href="/manifest.json" crossorigin="use-credentials"><link rel="apple-touch-icon" href="/icon.png">
<meta name="apple-mobile-web-app-capable" content="yes"><meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="apple-mobile-web-app-title" content="Whale">`;
const crypto = require("crypto");
const session = () => crypto.createHmac("sha256", CFG.token).update("whale-session").digest("hex");
const same = (x, y) => { const a = Buffer.from(x), b = Buffer.from(y); return a.length === b.length && crypto.timingSafeEqual(a, b); };
let fails = 0, lockedUntil = 0;

const LOGIN = msg => `<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">${HEAD}<title>Whale Radar</title>
<style>body{margin:0;min-height:100vh;display:grid;place-items:center;background:#07090f;color:#fff;font:16px system-ui,sans-serif}
form{width:min(320px,86vw);text-align:center}input,button{width:100%;box-sizing:border-box;font:inherit;padding:14px;border-radius:14px;border:1px solid #252d44;background:#151a29;color:#fff;margin-top:12px}
button{background:#5b9dff;color:#05122b;font-weight:700}p{color:#ff5c7a;font-size:14px}</style></head><body>
<form method="post" action="/login"><h1>🐋 Whale Radar</h1><input type="password" name="password" placeholder="كلمة السر" autocomplete="current-password" required><button>دخول</button><p>${msg}</p></form></body></html>`;

function login(req, res, send) {
  let body = "";
  req.on("data", c => { body += c; if (body.length > 1000) req.destroy(); });
  req.on("end", () => {
    const now = Date.now();
    if (now < lockedUntil) return send(429, "text/html", LOGIN("محاولات كثيرة، انتظر 15 دقيقة"));
    if (!same(new URLSearchParams(body).get("password") || "", CFG.token)) {
      if (++fails >= 5) { fails = 0; lockedUntil = now + 15 * 60e3; }
      return send(401, "text/html", LOGIN("كلمة السر غير صحيحة"));
    }
    fails = 0;
    const secure = req.headers["x-forwarded-proto"] === "https" ? "; Secure" : "";
    res.writeHead(303, { Location: "/", "Set-Cookie": "wr=" + session() + "; Path=/; HttpOnly; SameSite=Strict; Max-Age=31536000" + secure });
    res.end();
  });
}

function authorized(req) {
  if (!CFG.token) return false;
  const cookie = /(?:^|;\s*)wr=([a-f0-9]+)/.exec(req.headers.cookie || "");
  return !!cookie && same(cookie[1], session());
}

function handler(req, res) {
  const p = req.url.split("?")[0];
  const send = (code, type, body) => { res.writeHead(code, {
    "Content-Type": type + "; charset=utf-8", "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer"
  }); res.end(body); };
  const json = (code, o) => send(code, "application/json", JSON.stringify(o));
  if ((req.method === "GET" || req.method === "HEAD") && p === "/health") return json(200, { ok: true, feed: Date.now() - lastMessageAt <= CFG.feedStaleMs });
  if (req.method === "GET" && p === "/icon.png") { res.writeHead(200, { "Content-Type": "image/png" }); return res.end(ICON); }
  if (req.method === "GET" && p === "/manifest.json") return send(200, "application/manifest+json", MANIFEST);
  if (req.method === "POST" && p === "/login" && CFG.token) return login(req, res, send);
  // كل ما بعد هذا السطر خاص بك
  if (CFG.token && !authorized(req)) return p === "/" ? send(200, "text/html", LOGIN("")) : json(401, { ok: false });
  if (req.method === "GET" && p === "/") return send(200, "text/html", HTML.replace("<title>", HEAD + "<title>"));
  if (req.method === "GET" && p === "/api/state") return json(200, snapshot());
  if (req.method === "GET" && p === "/api/trades.csv") {
    const cols = ["symbol","side","entry","exit","notional","leverage","fees","pnl","reason","score","usd","dominance","trend","spreadPct","openedAt","closedAt"];
    return send(200, "text/csv", "\uFEFF" + [cols.join(","), ...state.history.map(t => cols.map(c => t[c] ?? t.why?.[c] ?? "").join(","))].join("\n"));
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
  if (req.method === "POST" && p === "/api/settings") {
    if (!authorized(req)) return json(401, { ok: false });
    let body = "";
    req.on("data", c => { body += c; if (body.length > 2000) req.destroy(); });
    req.on("end", () => {
      let input;
      try { input = JSON.parse(body); } catch { return json(400, { ok: false, error: "طلب غير صالح" }); }
      const error = applySettings(input);
      if (error) return json(400, { ok: false, error });
      log("تم تحديث الإعدادات");
      save(); saveRemoteSoon();
      json(200, { ok: true });
    });
    return;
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
      save(); saveRemoteSoon();
      json(200, { ok: true });
    });
    return;
  }
  json(404, { ok: false });
}

if (require.main === module) {
  // هذا الإصدار لا يحتوي على أي endpoint لإرسال أوامر تداول إلى Binance.
  if (typeof WebSocket === "undefined") { console.error("يحتاج Node.js 22 أو أحدث"); process.exit(1); }
  (async () => {
  load();
  await loadRemote();
  if (state.settings) applySettings(state.settings);
  http.createServer(handler).listen(CFG.port, "0.0.0.0", () => log("V14 يعمل على المنفذ " + CFG.port));
  connect();
  discover();
  setInterval(tick, 1000);
  setInterval(save, 60e3);
  setInterval(discover, 5 * 60e3);
  process.on("SIGTERM", async () => { save(); await saveRemote(); process.exit(0); });
  setInterval(saveRemote, 5 * 60e3);
  })();
}

module.exports = { applySettings, currentSettings, loadRemote, saveRemote, DB, triggerPrice, CFG, state, market, onTrade, onQuote, followWhales, expire, measure, verdict, wanted, open, close, checkExit, equity, unrealizedNet, handler, setFeed: t => { lastMessageAt = t; } };
