// WHALE RADAR V18.2 — تداول ورقي فقط على بيانات Binance Spot العامة، لا يرسل أوامر إلى Binance
// يحتاج Node.js 22+ (لوجود WebSocket المدمج). بدون مكتبات خارجية.
// ADMIN_TOKEN: كلمة سر أزرار التحكم (بدونها الأزرار معطلة).
"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");
const zlib = require("zlib");

const V18 = Object.freeze({
  version: "18.2", personality: "adaptive", risk: "balanced",
  learning: "shadow", paperOnly: true
});
const CFG = {
  port: Number(process.env.PORT || 3000),
  stateFile: process.env.STATE_FILE || path.join(__dirname, "state-v5.json"),
  token: process.env.ADMIN_TOKEN || "",
  ws: process.env.BINANCE_WS || "wss://stream.binance.com:9443/stream",
  rest: process.env.BINANCE_REST || "https://api.binance.com",
  // السماح بضم العملات الكبيرة عبر INCLUDE_MAJORS=true مع إبقاء المستقرات والملفوفة مستبعدة
  exclude: [
    "WBTC","WBETH","BNSOL","PAXG","XAUT","USDC","FDUSD","TUSD","USDP","EUR","DAI","USD1","USDE","XUSD","RLUSD","BFUSD",
    ...(process.env.INCLUDE_MAJORS === "true" ? [] : ["BTC","ETH","BNB","SOL","XRP","DOGE","ADA","TRX","AVAX","LINK","LTC","BCH","DOT","SUI","TON"])
  ].map(x => x + "USDT"),
  btcSymbol: "BTCUSDT",  // مرجع السوق الرئيسي لتأكيد الاتجاه وتسريع الاقتناص
  btcLookbackMs: 3 * 60e3, // نافذة قياس زخم البيتكوين المرجعي (3 دقائق)
  btcContraLimit: 0.0025,  // حد التحرك المعاكس للبيتكوين قبل إلغاء الإشارة (0.25%)
  burstMs: 10e3,           // نافذة قياس اندفاع دخول الحوت السريع (10 ثوانٍ)
  minVolume: 5e6,        // أقل سيولة يومية بالدولار
  minRange: Number(process.env.MIN_RANGE ?? (process.env.INCLUDE_MAJORS === "true" ? 0.015 : 0.05)), // أقل حركة يومية (1.5% عند ضم الكبرى، أو 5% افتراضياً)
  radarSize: 200,        // عدد العملات التي يراقبها الرادار (الأعلى تداولاً)
  whaleUsd: Number(process.env.WHALE_USD || (process.env.INCLUDE_MAJORS === "true" ? 2.5e5 : 1e5)),
  flowMs: 45e3,          // نافذة تجميع مشتريات أو مبيعات الحوت (أسرع لالتقاط البداية)
  dominance: 0.72,       // نسبة الاتجاه من إجمالي تداول النافذة
  repeatMs: 4 * 60e3,    // لا يتكرر تنبيه نفس العملة والاتجاه خلالها
  observeUsd: 5e4,       // المختبر يرصد من هذا المبلغ (بدون تداول)
  minStudies: Number(process.env.MIN_STUDIES || 100), requireEdge: process.env.REQUIRE_EDGE === "true",        // أقل عدد حالات قبل أن يرفض المختبر نوعاً خاسراً
  followMs: 10 * 60e3,   // مدة متابعة عملة الحوت
  entryWindowMs: 45e3,   // مهلة الدخول السريعة بعد رصد الحوت
  maxChase: 0.012,       // لا دخول إذا ابتعد السعر أكثر من 1.2%
  maxAdverse: 0.004,     // إلغاء الإشارة إذا تحرك السعر ضدها 0.4%
  maxSpread: 0.003,      // رفض الدخول إذا تجاوز فرق العرض والطلب 0.3%
  maxEntrySpread: 0.0005, // حد السبريد المسموح للدخول الفعلي (0.05%)
  minEntryScore: 75,      // الحد الأدنى لدرجة الإشارة للدخول الفعلي
  requireTrendAligned: true, // اشتراط توافق اتجاه 15 دقيقة ("مع")
  closeOnCounterWhale: false, // إيقاف الإغلاق الفوري عند ظهور "حوت معاكس"
  initialBalance: 100,
  fee: Number(process.env.FEE || 0.0005), // Futures taker 0.05% لكل جهة (0.045% مع BNB) — عدّلها عبر FEE
  slippage: 0.0002,      // 0.02% لكل جهة، إضافة إلى فرق العرض والطلب
  stopUsd: 2,            // سقف صافي الخسارة المستهدفة للصفقة (بعد الرسوم)
  targetUsd: 3,          // هدف ربح استراتيجيات البطولة A–G فقط (البوت الحي يستخدم tp1R/tp2R)
  tp1Ratio: 0.5,         // إغلاق 50% من الصفقة عند هدف 1
  tp1R: 1.0,             // هدف 1 = 1x من مخاطرة الوقف الديناميكي
  tp2R: 2.2,             // هدف 2 = 2.2x من مخاطرة الوقف الديناميكي
  trailMult: 2.0,        // مسافة الوقف المتحرك = مضاعف ضوضاء العملة
  marginUsd: 50,         // المبلغ المحجوز لكل صفقة
  leverage: [3, 5],      // رافعة ورقية: الصفقة الأولى 3x، والثانية على عملة أخرى 5x
  maxHoldMs: 10 * 60e3,  // إغلاق الصفقة بعد 10 دقائق
  confirm: 0.0005,       // تأكيد أسرع (0.05%) عند توافق الحوت أو دعم البيتكوين
  maxPositions: 2,
  dailyLossUsd: 20,      // قفل التداول عند خسارة 20$ في اليوم
  cooldownMs: 10 * 60e3,
  quoteStaleMs: 10e3,
  feedStaleMs: 5e3,
  historyLimit: 5000,
  studiesLimit: 3000,
  arenaMaxTotal: 24,
  arenaMaxPerStrategy: 6,
  timezone: "Asia/Riyadh",
};

const EXCLUDED = new Set(CFG.exclude); // مستبعدة من الحيتان والتداول، لكن تبقى بياناتها للمرجع (BTC)

const state = {
  balance: CFG.initialBalance, running: true, positions: [], history: [],
  cooldown: {}, whales: [], studies: [], arena: { seen: {}, pos: [], stats: {}, trades: [] }, day: "", dayStart: CFG.initialBalance, dailyLocked: false, logs: []
};
const market = new Map();
let ws = null, lastMessageAt = 0, socketOpenedAt = 0, reconnectDelay = 8000, radar = [], msgId = 1, pending = [], lastSubKey = "";

function log(msg) {
  state.logs.unshift({ time: new Date().toISOString(), msg });
  state.logs.length = Math.min(state.logs.length, 60);
  console.log(msg);
}

// ===== الإعدادات القابلة للتغيير من التطبيق: [أقل، أعلى] =====
const LIMITS = {
  stopUsd: [0.5, 1000], targetUsd: [0.5, 3000], marginUsd: [25, 10000],
  leverage1: [1, 10], leverage2: [1, 10], maxPositions: [1, 5],
  dailyLossUsd: [1, 100000], whaleUsd: [50000, 10000000],
  dominancePct: [55, 95], holdMin: [1, 240],
  tp1Pct: [20, 80], tp1R: [0.5, 5], tp2R: [1.0, 10], trailMult: [1.0, 6.0]
};

function currentSettings() {
  return {
    stopUsd: CFG.stopUsd, targetUsd: CFG.targetUsd, marginUsd: CFG.marginUsd,
    leverage1: CFG.leverage[0], leverage2: CFG.leverage[1], maxPositions: CFG.maxPositions,
    dailyLossUsd: CFG.dailyLossUsd, whaleUsd: CFG.whaleUsd,
    dominancePct: Math.round(CFG.dominance * 100), holdMin: CFG.maxHoldMs / 60e3,
    tp1Pct: Math.round(CFG.tp1Ratio * 100), tp1R: CFG.tp1R, tp2R: CFG.tp2R, trailMult: CFG.trailMult
  };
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
  if (x.tp2R <= x.tp1R) return "هدف 2 (R) لازم يكون أكبر من هدف 1 (R)";
  const biggest = x.marginUsd * Math.max(x.leverage1, x.leverage2);
  if (x.stopUsd < biggest * 0.005) return "الوقف ضيق جداً على هذا الحجم: أقل وقف " + (biggest * 0.005).toFixed(2) + "$";
  Object.assign(CFG, {
    stopUsd: x.stopUsd, targetUsd: x.targetUsd, marginUsd: x.marginUsd,
    leverage: [x.leverage1, x.leverage2], maxPositions: x.maxPositions,
    dailyLossUsd: x.dailyLossUsd, whaleUsd: x.whaleUsd,
    dominance: x.dominancePct / 100, maxHoldMs: x.holdMin * 60e3,
    tp1Ratio: x.tp1Pct / 100, tp1R: x.tp1R, tp2R: x.tp2R, trailMult: x.trailMult
  });
  if (JSON.stringify(state.settings || {}) !== JSON.stringify(x)) state.cfgVersion = (state.cfgVersion || 0) + 1;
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
      if (data) { Object.assign(state, JSON.parse(zlib.gunzipSync(Buffer.from(data, "base64")))); normalizeState(); }
      DB.ok = true;
      return log("قاعدة البيانات متصلة");
    } catch (e) { console.error("db load:", e.message); }
  }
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
  const btc = btcContext(now);
  const btcAligned = !btc.available || btc.dir === 0 ? "محايد" : (btc.dir === dir ? "مع BTC" : "عكس BTC");
  const dominance = w.dom ?? CFG.dominance;
  const score = Math.round(Math.min(35, 18 * w.usd / CFG.whaleUsd)
    + Math.max(0, Math.min(25, (dominance - 0.55) / 0.45 * 25))
    + (trend === "مع" ? 20 : trend === "عكس" ? 0 : 10)
    + (btcAligned === "مع BTC" ? 20 : btcAligned === "عكس BTC" ? 0 : 10));
  return {
    score, usd: Math.round(w.usd), burstUsd: Math.round(w.burstUsd || 0),
    tier: w.tier || whaleTier(w.usd), btcAligned,
    dominance: Math.round(dominance * 100), trend,
    spreadPct: +((q.ask - q.bid) / q.bid * 100).toFixed(3)
  };
}

function learning() {
  const rows = [
    ["مع اتجاه BTC الرئيسي", t => t.why.btcAligned === "مع BTC"],
    ["عكس اتجاه BTC الرئيسي", t => t.why.btcAligned === "عكس BTC"],
    ["حوت 1 مليون+", t => (t.why.usd ?? 0) >= 1e6],
    ["حوت 250 ألف - 1 مليون", t => (t.why.usd ?? 0) >= 25e4 && (t.why.usd ?? 0) < 1e6],
    ["حوت 100-250 ألف", t => (t.why.usd ?? 0) >= 1e5 && (t.why.usd ?? 0) < 25e4],
    ["درجة 70 وأعلى", t => t.why.score >= 70],
    ["درجة 50 إلى 69", t => t.why.score >= 50 && t.why.score < 70],
    ["درجة أقل من 50", t => t.why.score < 50],
    ["مع اتجاه 15 دقيقة", t => t.why.trend === "مع"],
    ["عكس اتجاه 15 دقيقة", t => t.why.trend === "عكس"]
  ];
  const known = state.history.filter(t => t.why && !t.partial); // السجل النهائي pnl فيه يشمل الجزئي، فنستبعد الجزئي لمنع العد المزدوج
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

function normalizeState() {
  for (const key of ["positions", "history", "whales", "studies", "logs"]) if (!Array.isArray(state[key])) state[key] = [];
  if (!state.cooldown || typeof state.cooldown !== "object") state.cooldown = {};
  const a = state.arena = (state.arena && typeof state.arena === "object") ? state.arena : {};
  if (!Array.isArray(a.pos)) a.pos = [];
  if (!Array.isArray(a.trades)) a.trades = [];
  if (!a.seen || typeof a.seen !== "object") a.seen = {};
  if (!a.stats || typeof a.stats !== "object") a.stats = {};
  state.balance = Math.max(0, Number(state.balance) || 0);
  state.positions = state.positions.filter(p => p && typeof p.symbol === "string" && ["LONG", "SHORT"].includes(p.side) && Number.isFinite(p.entry) && Number.isFinite(p.qty));
  a.pos = a.pos.filter(p => p && typeof p.symbol === "string" && ["LONG", "SHORT"].includes(p.side) && Number.isFinite(p.entry) && Number.isFinite(p.qty));
  state.history = state.history.slice(0, CFG.historyLimit);
  state.studies = state.studies.slice(0, CFG.studiesLimit);
}

function load() {
  if (!fs.existsSync(CFG.stateFile)) return;
  try {
    const saved = JSON.parse(fs.readFileSync(CFG.stateFile, "utf8"));
    if (!saved || typeof saved !== "object" || !Number.isFinite(Number(saved.balance))) throw new Error("بنية ملف الحالة غير صالحة");
    Object.assign(state, saved);
    normalizeState();
  } catch (e) {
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
  lastSubKey = "";
}

// ===== مرجع البيتكوين الرئيسي وسلوك حجم دخول الحوت =====
function whaleTier(usd) {
  if (usd >= 5e6) return "5 مليون+";
  if (usd >= 1e6) return "1-5 مليون";
  if (usd >= 25e4) return "250 ألف - 1 مليون";
  if (usd >= 1e5) return "100-250 ألف";
  return "50-100 ألف";
}

function recentBurstUsd(m, side, nowSec) {
  const minSec = nowSec - Math.floor(CFG.burstMs / 1000);
  let sum = 0;
  for (let i = m.flow.length - 1; i >= 0; i--) {
    if (m.flow[i].sec < minSec) break;
    sum += m.flow[i][side];
  }
  return sum;
}

function btcContext(now = Date.now()) {
  const bm = market.get(CFG.btcSymbol);
  const px = bm?.quote ? (bm.quote.bid + bm.quote.ask) / 2 : bm?.px;
  if (!bm || !(px > 0) || (bm.pxAt && now - bm.pxAt > 15e3)) {
    return { available: false, movePct: 0, dir: 0, label: "غير متاح" };
  }
  const mins = bm.mins || [];
  const lookbackMins = Math.max(1, Math.round(CFG.btcLookbackMs / 60e3));
  const curMin = Math.floor(now / 60e3);
  const anchor = mins.find(x => x[0] >= curMin - lookbackMins) || mins[0];
  const basePx = anchor ? anchor[1] : px;
  const movePct = basePx > 0 ? (px - basePx) / basePx : 0;
  const dir = movePct > 0.0003 ? 1 : movePct < -0.0003 ? -1 : 0;
  const label = dir > 0 ? `صاعد +${(movePct * 100).toFixed(2)}%`
    : dir < 0 ? `هابط ${(movePct * 100).toFixed(2)}%`
    : `عرضي ${(movePct * 100).toFixed(2)}%`;
  return { available: true, px, movePct, dir, label };
}

// الحوت: مشتريات (أو مبيعات) مجموعها يبلغ حد الحوت خلال النافذة الزمنية، وهي الغالبة على التداول
function onTrade(s, price, qty, buyerIsMaker, t, now = Date.now()) {
  if (!(price > 0 && qty > 0)) return;
  const m = sym(s), side = buyerIsMaker ? "sell" : "buy", sec = Math.floor(t / 1000);
  let b = m.flow[m.flow.length - 1];
  if (!b || b.sec !== sec) m.flow.push(b = { sec, buy: 0, sell: 0, p: price });
  b[side] += price * qty;
  m[side] += price * qty;
  m.px = price; m.pxAt = now;
  const minute = Math.floor(now / 60e3);
  m.mins = m.mins || [];
  if (!m.mins.length || m.mins[m.mins.length - 1][0] !== minute) m.mins.push([minute, price]);
  while (m.mins[0][0] < minute - 15) m.mins.shift();
  while (m.flow[0].sec <= sec - CFG.flowMs / 1000) {
    const old = m.flow.shift();
    m.buy -= old.buy; m.sell -= old.sell;
  }
  if (EXCLUDED.has(s)) return;
  const usd = m[side], dir = buyerIsMaker ? "SELL" : "BUY";
  if (usd < (m.buy + m.sell) * CFG.dominance) return;
  if (usd >= CFG.observeUsd) study(s, m, dir, usd, price, now);
  if (usd < CFG.whaleUsd) return;
  const prev = m.last[dir];
  if (prev && now - prev.at < CFG.repeatMs) {
    if (now - prev.at < CFG.flowMs) prev.usd = Math.max(prev.usd, usd);
    return;
  }
  const burstUsd = recentBurstUsd(m, side, sec);
  const btc = btcContext(now);
  const event = m.last[dir] = {
    symbol: s, side: dir, usd, burstUsd, tier: whaleTier(usd),
    btcMovePct: btc.available ? btc.movePct : null,
    price, at: now, dom: usd / (m.buy + m.sell), from: m.flow[0].p, noise: noiseOf(m), status: "يتابع"
  };
  state.whales.unshift(event);
  state.whales.length = Math.min(state.whales.length, 30);
  pending.push(event);
  arenaSignal(event, now);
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

function verdict(w) {
  const same = state.studies.filter(x => x.side === w.side && Number.isFinite(x.r5));
  let group = same.filter(x => x.symbol === w.symbol);
  if (group.length < CFG.minStudies) group = same.filter(x => size(x.usd) === size(w.usd));
  if (group.length < CFG.minStudies) return !CFG.requireEdge; // REQUIRE_EDGE=true: لا دخول بدون دليل كافٍ
  const v = group.map(x => x.r5), n = v.length, mean = v.reduce((a, b) => a + b, 0) / n;
  if (!CFG.requireEdge) return mean > 0;
  const sd = Math.sqrt(v.reduce((a, b) => a + (b - mean) ** 2, 0) / Math.max(1, n - 1));
  return mean - 1.64 * sd / Math.sqrt(n) > 0; // الحد الأدنى للثقة 95% (أحادي) فوق الصفر
}

function onQuote(s, bid, ask, now = Date.now()) {
  if (!(bid > 0 && ask >= bid)) return;
  const m = sym(s);
  m.quote = { bid, ask, at: now };
  for (const x of state.studies) {
    if (now - x.at > 5000) break; // الدراسات مرتبة من الأحدث، فلا حاجة لمسح الباقي
    if (x.symbol !== s || x.entryHasQuote || now < x.at) continue;
    x.entryRef = x.side === "BUY" ? ask : bid;
    x.entryHasQuote = true;
  }
  checkExit(s, now);
  arenaQuote(s, now);
}

// اقتناص سريع مع الحوت وتوافق مع اتجاه البيتكوين الرئيسي
function followWhales(now = Date.now()) {
  const btc = btcContext(now);
  pending = pending.filter(w => {
    if (now - w.at > CFG.entryWindowMs) { w.status = "لم يدخل"; return false; }
    if (!verdict(w)) { w.status = "المختبر رفضه"; return false; }
    if (!fresh(w.symbol, now)) return true;
    const q = market.get(w.symbol).quote;
    const dir = w.side === "BUY" ? 1 : -1;
    const side = dir === 1 ? "LONG" : "SHORT";
    if (CFG.closeOnCounterWhale) {
      const against = state.positions.find(p => p.symbol === w.symbol && p.side !== side);
      if (against) close(against, "حوت معاكس", now);
    }

    // إذا تحرك البيتكوين عكس اتجاه الحوت بقوة واضحة، نلغي الاقتناص فوراً
    if (btc.available && dir * btc.movePct < -CFG.btcContraLimit) {
      w.status = "أُلغي: عكس BTC";
      return false;
    }

    const move = dir * ((q.bid + q.ask) / 2 / w.price - 1);
    if (move > CFG.maxChase) { w.status = "فات السعر"; return false; }
    if (move < -CFG.maxAdverse) { w.status = "أُلغي: تحرك عكسي"; return false; }

    // اقتناص أسرع إذا كان الحوت مندفعا بقوة أو متوافقاً مع حركة البيتكوين
    const strongBurst = (w.burstUsd || 0) >= w.usd * 0.5;
    const btcSupports = btc.available && dir * btc.movePct > 0.0005;
    const neededMove = (strongBurst || btcSupports) ? Math.min(CFG.confirm, 0.0002) : CFG.confirm;
    if (move < neededMove) return true;

    const why = reasonFor(w, q, now);
    const spreadRatio = (q.ask - q.bid) / ((q.ask + q.bid) / 2);
    if (Number.isFinite(CFG.maxEntrySpread) && spreadRatio > CFG.maxEntrySpread) {
      w.status = "تخطي: سبريد مرتفع";
      return true;
    }
    if (CFG.requireTrendAligned && why.trend !== "مع") {
      w.status = "تخطي: عكس الاتجاه";
      return false;
    }
    if (Number.isFinite(CFG.minEntryScore) && why.score < CFG.minEntryScore) {
      w.status = "تخطي: درجة منخفضة";
      return false;
    }

    if (!open(w.symbol, side, now, why)) return true;
    w.status = btcSupports ? "اقتناص مع BTC" : "دخل صفقة";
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

// ===== حساب الوقف الديناميكي، هدف 1، هدف 2، ومسافة الوقف المتحرك =====
function planTargets(s, side, entry, qty, notional, quote) {
  const long = side === "LONG";
  const m = market.get(s);
  const noise = noiseOf(m);
  const spread = (quote.ask - quote.bid) / ((quote.ask + quote.bid) / 2);

  // مسافة الوقف الديناميكية: مضاعف ضوضاء العملة + هامش السبريد والرسوم (بحد أدنى 0.35% وحد أقصى 1.8%)
  const rawStopPct = Math.max(0.0035, Math.min(0.018, noise * 2.5 + spread + CFG.fee));
  const rawRiskUsd = notional * rawStopPct;

  // لا تتجاوز الخسارة الصافية سقف stopUsd المحدد في الإعدادات
  const riskUsd = Math.min(CFG.stopUsd, Math.max(0.5, rawRiskUsd));
  const sl = triggerPrice(long, entry, qty, -riskUsd);

  // حساب هدف 1 وهدف 2 بناءً على مضاعف المخاطرة (R) بعد تغطية الرسوم
  const tp1Net = Math.max(0.25, riskUsd * CFG.tp1R);
  const tp2Net = Math.max(tp1Net + 0.3, riskUsd * CFG.tp2R);

  const tp1 = triggerPrice(long, entry, qty, tp1Net);
  const tp2 = triggerPrice(long, entry, qty, tp2Net);

  // مسافة التتبع للوقف المتحرك (تتكيف مع ضوضاء العملة)
  const trailPct = Math.max(0.003, Math.min(0.015, noise * CFG.trailMult));

  return { sl, tp1, tp2, riskUsd, tp1Net, tp2Net, targetNetUsd: tp2Net, trailPct };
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
  const used = state.positions.reduce((x, p) => x + (p.margin ?? p.notional), 0);
  const margin = Math.min(CFG.marginUsd, state.balance / CFG.maxPositions, state.balance - used);
  if (margin < 25) return false;
  const leverage = CFG.leverage[Math.min(state.positions.length, CFG.leverage.length - 1)];
  const notional = margin * leverage;
  const long = side === "LONG", entry = fill(quote, long), qty = notional / entry;

  const plan = planTargets(s, side, entry, qty, notional, quote);

  state.positions.push({
    symbol: s, side, entry, margin, leverage, notional, qty, initialQty: qty, why, cfgv: state.cfgVersion || 0,
    sl: plan.sl, initialSl: plan.sl,
    tp1: plan.tp1, tp2: plan.tp2, tp: plan.tp2,
    targetNetUsd: plan.targetNetUsd,
    realizedPartialPnl: 0,
    tp1Hit: false,
    bestPx: long ? quote.bid : quote.ask,
    trailPct: plan.trailPct,
    riskUsd: plan.riskUsd,
    openedAt: new Date(now).toISOString()
  });

  log(`فتح ورقي ${side} ${s} | وقف ${plan.riskUsd.toFixed(2)}$ | TP1 ${plan.tp1Net.toFixed(2)}$ | TP2 ${plan.tp2Net.toFixed(2)}$`);
  notify(`فتح ورقي ${long ? "شراء " : "بيع "}${s} | ${leverage}x | وقف ${plan.riskUsd.toFixed(2)}$ | هدف1 ${plan.tp1Net.toFixed(2)}$ | هدف2 ${plan.tp2Net.toFixed(2)}$` + (why ? ` | الدرجة ${why.score}` : ""));
  save(); saveRemoteSoon();
  return true;
}

// إغلاق جزئي عند تحقق هدف 1 (TP1)
function closePartial(p, ratio, reason, now) {
  const quote = market.get(p.symbol)?.quote;
  if (!quote || now - quote.at > CFG.quoteStaleMs) return false;

  const closeQty = p.qty * ratio;
  const closeMargin = p.margin * ratio;
  const closeNotional = p.notional * ratio;

  const long = p.side === "LONG", exit = fill(quote, !long);
  const gross = (long ? exit - p.entry : p.entry - exit) * closeQty;
  const fees = (p.entry + exit) * closeQty * CFG.fee;
  const pnl = gross - fees;

  state.balance += pnl;
  p.realizedPartialPnl = (p.realizedPartialPnl || 0) + pnl;
  p.qty -= closeQty;
  p.margin -= closeMargin;
  p.notional -= closeNotional;

  // إعادة تسعير TP2 للكمية المتبقية حتى يبقى صافي الهدف الكلي ثابتاً بعد TP1.
  if (p.qty > 0 && Number.isFinite(p.targetNetUsd)) {
    const remainingTarget = Math.max(0.05, p.targetNetUsd - p.realizedPartialPnl);
    p.tp2 = triggerPrice(long, p.entry, p.qty, remainingTarget);
    p.tp = p.tp2;
  }

  state.history.unshift({
    ...p, qty: closeQty, margin: closeMargin, notional: closeNotional,
    exit, fees, pnl, reason, partial: true, closedAt: new Date(now).toISOString()
  });
  state.history.length = Math.min(state.history.length, CFG.historyLimit);

  // بعد هدف 1: نقل الوقف لتأمين نقطة الدخول + تغطية الرسوم على الأقل
  const breakEven = triggerPrice(long, p.entry, p.qty, 0.05);
  p.sl = long ? Math.max(p.sl, breakEven) : Math.min(p.sl, breakEven);

  log(`إغلاق جزئي ${p.symbol} (${reason} - ${Math.round(ratio * 100)}%) | ${pnl > 0 ? "+" : ""}${pnl.toFixed(3)}$ وتأمين الدخول`);
  notify(`تحقق ${reason} على ${p.symbol} (${Math.round(ratio * 100)}%) ${pnl > 0 ? "+" : ""}${pnl.toFixed(2)}$ | تم تأمين الدخول وتفعيل الوقف المتحرك`);
  save(); saveRemoteSoon();
  return true;
}

function close(p, reason, now) {
  const quote = market.get(p.symbol)?.quote;
  if (!quote || now - quote.at > CFG.quoteStaleMs) {
    if (!p.exitPending) {
      p.exitPending = true;
      p.exitPendingReason = reason;
      log("تعذر إغلاق " + p.symbol + " لقدم السعر؛ الصفقة معلّقة حتى وصول سعر حديث");
      save();
    }
    return false;
  }
  rollDay(now);
  const long = p.side === "LONG", exit = fill(quote, !long);
  const gross = (long ? exit - p.entry : p.entry - exit) * p.qty;
  const fees = (p.entry + exit) * p.qty * CFG.fee;
  const finalPnl = gross - fees;
  const pnl = finalPnl + (p.realizedPartialPnl || 0);
  state.balance += finalPnl;
  const idx = state.positions.indexOf(p);
  if (idx !== -1) state.positions.splice(idx, 1);
  state.history.unshift({ ...p, exit, fees, pnl, reason, closedAt: new Date(now).toISOString() });
  state.history.length = Math.min(state.history.length, CFG.historyLimit);
  if (pnl < 0) state.cooldown[p.symbol] = now + CFG.cooldownMs;
  log("إغلاق " + p.symbol + " " + reason + " | إجمالي الصفقة " + pnl.toFixed(3) + "$");
  notify("إغلاق " + p.symbol + " (" + reason + ") إجمالي الصفقة " + (pnl > 0 ? "+" : "") + pnl.toFixed(2) + "$ | الرصيد " + state.balance.toFixed(2) + "$");
  save(); saveRemoteSoon();
  return true;
}

function checkExit(s, now) {
  const p = state.positions.find(x => x.symbol === s);
  if (!p) return;
  const q = market.get(s).quote;
  if (!q || now - q.at > CFG.quoteStaleMs) return;
  if (p.exitPending) return close(p, p.exitPendingReason || "إغلاق معلّق", now);

  const long = p.side === "LONG";
  const px = long ? q.bid : q.ask;

  // 1) تحديث أفضل سعر وصلت له الصفقة
  if (!Number.isFinite(p.bestPx)) p.bestPx = px;
  else p.bestPx = long ? Math.max(p.bestPx, px) : Math.min(p.bestPx, px);

  // 2) تفعيل وتحريك الوقف المتحرك (Trailing Stop)
  // يبدأ التتبع بعد تحقق TP1 أو إذا تحرك السعر لصالح الصفقة بأكثر من 60% من مسافة TP1
  const tp1Dist = Math.abs((p.tp1 ?? p.tp) - p.entry);
  const favDist = long ? (p.bestPx - p.entry) : (p.entry - p.bestPx);
  const trailActive = p.tp1Hit || (tp1Dist > 0 && favDist >= tp1Dist * 0.6);

  if (trailActive) {
    const trailPct = p.trailPct || 0.005;
    const candidateSl = long ? p.bestPx * (1 - trailPct) : p.bestPx * (1 + trailPct);
    const updatedSl = long ? Math.max(p.sl, candidateSl) : Math.min(p.sl, candidateSl);
    if (updatedSl !== p.sl) {
      p.sl = updatedSl;
      p.trailing = true;
    }
  }

  // 3) التحقق من هدف 1 (TP1) للإغلاق الجزئي مرة واحدة
  if (!p.tp1Hit && Number.isFinite(p.tp1) && (long ? px >= p.tp1 : px <= p.tp1)) {
    p.tp1Hit = true;
    const ratio = CFG.tp1Ratio;
    if (ratio > 0 && ratio < 1 && p.margin * ratio >= 10) {
      closePartial(p, ratio, "TP1", now);
    }
  }

  // 4) التحقق من هدف 2 (TP2)
  const target2 = p.tp2 ?? p.tp;
  if (long ? px >= target2 : px <= target2) return close(p, "TP2", now);

  // 5) التحقق من الوقف (سواء كان وقفاً أولياً أو وقفاً متحركاً)
  if (long ? px <= p.sl : px >= p.sl) {
    const exitTag = p.trailing ? "وقف متحرك" : "SL";
    return close(p, exitTag, now);
  }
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

// ===== بطولة الاستراتيجيات: ثمان طرق تتداول ورقياً على نفس الحيتان، بمعزل عن رصيدك =====
const STRATEGIES = {
  A: "الحالية",
  B: "النظيفة (فرق سعر ضيق)",
  C: "الموجتين",
  D: "الصياد الصبور",
  E: "عكس الحوت",
  F: "حوت له أثر (بدون امتصاص)",
  G: "ضد الحوت الممتص",
  H: "أهداف 1 و2 + وقف متحرك"
};
let arenaPending = [];

// ===== كاشف الامتصاص: فلوس دخلت لكن السعر ما تحرك =====
function noiseOf(m) {
  const x = m?.mins || [];
  if (x.length < 6) return 0.001;
  let sum = 0;
  for (let i = 1; i < x.length; i++) sum += Math.abs(x[i][1] / x[i - 1][1] - 1);
  return Math.max(0.001, sum / (x.length - 1));
}

function arenaSignal(w, now) {
  const a = state.arena;
  if (CFG.closeOnCounterWhale) {
    for (const p of [...a.pos])
      if (p.symbol === w.symbol && p.side !== (w.side === "BUY" ? "LONG" : "SHORT")) arenaClose(p, "حوت معاكس", now);
  }
  const key = w.symbol + w.side, prev = a.seen[key];
  a.seen[key] = now;
  for (const id of ["A", "B", "E", "H"]) arenaPending.push({ id, w, until: now + CFG.entryWindowMs });
  if (prev && now - prev <= 15 * 60e3) arenaPending.push({ id: "C", w, until: now + CFG.entryWindowMs });
  arenaPending.push({ id: "D", w, until: now + 5 * 60e3, peak: 0, low: null });
  arenaPending.push({ id: "F", w, until: now + 30e3 + CFG.entryWindowMs });
  if (arenaPending.length > 300) arenaPending.splice(0, arenaPending.length - 300);
}

function arenaOpen(c, side, now) {
  const a = state.arena, s = c.w.symbol, q = market.get(s).quote;
  if (a.pos.some(p => p.id === c.id && p.symbol === s)) return;
  if (a.pos.length >= CFG.arenaMaxTotal) return;
  if (a.pos.filter(p => p.id === c.id).length >= CFG.arenaMaxPerStrategy) return;
  const long = side === "LONG", entry = fill(q, long), notional = CFG.marginUsd * CFG.leverage[0], qty = notional / entry;
  if (c.id === "H") {
    const plan = planTargets(s, side, entry, qty, notional, q);
    a.pos.push({
      id: c.id, symbol: s, side, entry, qty, initialQty: qty, at: now, cfgv: state.cfgVersion || 0,
      sl: plan.sl, tp1: plan.tp1, tp2: plan.tp2, tp: plan.tp2,
      targetNetUsd: plan.targetNetUsd,
      tp1Hit: false, bestPx: long ? q.bid : q.ask, trailPct: plan.trailPct,
      realizedPartial: 0, realizedFees: 0
    });
  } else {
    a.pos.push({ id: c.id, symbol: s, side, entry, qty, at: now, cfgv: state.cfgVersion || 0,
      sl: triggerPrice(long, entry, qty, -CFG.stopUsd), tp: triggerPrice(long, entry, qty, CFG.targetUsd) });
  }
}

function arenaClose(p, reason, now) {
  const q = market.get(p.symbol)?.quote;
  if (!q || now - q.at > CFG.quoteStaleMs) return;
  const a = state.arena, long = p.side === "LONG", exit = fill(q, !long);
  const fees = (p.entry + exit) * p.qty * CFG.fee;
  const remPnl = (long ? exit - p.entry : p.entry - exit) * p.qty - fees;
  const totalPnl = remPnl + (p.realizedPartial || 0);
  const t = a.stats[p.id] || (a.stats[p.id] = { n: 0, wins: 0, pnl: 0, fees: 0, longPnl: 0 });
  t.n++; t.fees += (p.realizedFees || 0) + fees; t.pnl += totalPnl;
  if (totalPnl > 0) t.wins++;
  if (long) t.longPnl += totalPnl;
  const idx = a.pos.indexOf(p);
  if (idx !== -1) a.pos.splice(idx, 1);
  a.trades.unshift({ strategy: p.id, symbol: p.symbol, side: p.side, pnl: totalPnl, reason, cfgv: p.cfgv ?? 0, openedAt: new Date(p.at).toISOString(), closedAt: new Date(now).toISOString() });
  a.trades.length = Math.min(a.trades.length, 2000);
}

function arenaQuote(s, now) {
  const q = market.get(s)?.quote;
  if (!q || now - q.at > CFG.quoteStaleMs) return;
  for (const p of [...state.arena.pos]) {
    if (p.symbol !== s) continue;
    const long = p.side === "LONG", px = long ? q.bid : q.ask;

    if (p.id === "H") {
      if (!Number.isFinite(p.bestPx)) p.bestPx = px;
      else p.bestPx = long ? Math.max(p.bestPx, px) : Math.min(p.bestPx, px);

      const tp1Dist = Math.abs(p.tp1 - p.entry);
      const favDist = long ? (p.bestPx - p.entry) : (p.entry - p.bestPx);
      if (p.tp1Hit || (tp1Dist > 0 && favDist >= tp1Dist * 0.6)) {
        const candidateSl = long ? p.bestPx * (1 - p.trailPct) : p.bestPx * (1 + p.trailPct);
        const updatedSl = long ? Math.max(p.sl, candidateSl) : Math.min(p.sl, candidateSl);
        if (updatedSl !== p.sl) { p.sl = updatedSl; p.trailing = true; }
      }

      if (!p.tp1Hit && (long ? px >= p.tp1 : px <= p.tp1)) {
        p.tp1Hit = true;
        const closeQty = p.qty * CFG.tp1Ratio;
        const exit = fill(q, !long);
        const fees = (p.entry + exit) * closeQty * CFG.fee;
        const partPnl = (long ? exit - p.entry : p.entry - exit) * closeQty - fees;
        p.realizedPartial = (p.realizedPartial || 0) + partPnl;
        p.realizedFees = (p.realizedFees || 0) + fees;
        p.qty -= closeQty;
        if (p.qty > 0 && Number.isFinite(p.targetNetUsd)) {
          const remainingTarget = Math.max(0.05, p.targetNetUsd - p.realizedPartial);
          p.tp2 = triggerPrice(long, p.entry, p.qty, remainingTarget);
          p.tp = p.tp2;
        }
        const be = triggerPrice(long, p.entry, p.qty, 0.05);
        p.sl = long ? Math.max(p.sl, be) : Math.min(p.sl, be);
      }

      if (long ? px >= p.tp2 : px <= p.tp2) arenaClose(p, "TP2", now);
      else if (long ? px <= p.sl : px >= p.sl) arenaClose(p, p.trailing ? "وقف متحرك" : "SL", now);
    } else {
      if (long ? px <= p.sl : px >= p.sl) arenaClose(p, "SL", now);
      else if (long ? px >= p.tp : px <= p.tp) arenaClose(p, "TP", now);
    }
  }
}

function arenaTick(now = Date.now()) {
  for (const p of [...state.arena.pos]) if (now - p.at >= CFG.maxHoldMs) arenaClose(p, "انتهى الوقت", now);
  arenaPending = arenaPending.filter(c => {
    if (now > c.until) return false;
    const w = c.w;
    if (!fresh(w.symbol, now)) return true;
    const q = market.get(w.symbol).quote, dir = w.side === "BUY" ? 1 : -1;
    const spread = (q.ask - q.bid) / ((q.ask + q.bid) / 2);
    if (spread > (c.id === "B" ? 0.0005 : CFG.maxSpread)) return true;
    const move = dir * ((q.bid + q.ask) / 2 / w.price - 1);
    const side = dir === 1 ? "LONG" : "SHORT";
    if (c.id === "F" && w.absorbed === undefined) {
      if (now - w.at < 30e3) return true;
      const impact = dir * ((q.bid + q.ask) / 2 / w.from - 1);
      w.absorbed = impact < w.noise;
      if (w.absorbed) {
        arenaOpen({ id: "G", w }, dir === 1 ? "SHORT" : "LONG", now);
        return false;
      }
    }
    if (c.id === "D") {
      if (c.low === null) {
        c.peak = Math.max(c.peak, move);
        if (c.peak - move >= 0.003) c.low = move;
        return true;
      }
      c.low = Math.min(c.low, move);
      if (move - c.low < 0.0015) return true;
      arenaOpen(c, side, now);
      return false;
    }
    if (move > CFG.maxChase || move < -CFG.maxAdverse) return false;
    if (move < CFG.confirm) return true;
    arenaOpen(c, c.id === "E" ? (dir === 1 ? "SHORT" : "LONG") : side, now);
    return false;
  });
}

function arenaTable() {
  const a = state.arena;
  return Object.entries(STRATEGIES).map(([id, name]) => {
    const t = a.stats[id] || { n: 0, wins: 0, pnl: 0, fees: 0, longPnl: 0 };
    return { id, name, n: t.n, win: t.n ? t.wins / t.n : 0, pnl: t.pnl, longPnl: t.longPnl, open: a.pos.filter(p => p.id === id).length, avg: t.n ? t.pnl / t.n : 0 };
  }).sort((x, y) => (y.n > 0) - (x.n > 0) || y.pnl / (y.n || 1) - x.pnl / (x.n || 1));
}

function wanted(now = Date.now()) {
  return [...new Set([
    CFG.btcSymbol,
    ...state.whales.filter(w => now - w.at < CFG.followMs).map(w => w.symbol),
    ...state.positions.map(p => p.symbol),
    ...state.arena.pos.map(p => p.symbol),
    ...arenaPending.map(c => c.w.symbol),
    ...state.studies.filter(x => now - x.at < 17 * 60e3).map(x => x.symbol)
  ])];
}

let subscribed = new Set(), sending = false;
const netStats = { trades: 0, quotes: 0 };
// أرقام تشخيصية عامة (عدّادات فقط) تظهر في /health
function diag() {
  const bm = market.get(CFG.btcSymbol);
  return { radar: radar.length, wsRadar: needWsRadar, tickers: tickers.size, streams: subscribed.size,
    trades: netStats.trades, quotes: netStats.quotes, btcMins: bm?.mins?.length || 0,
    btcPxAgeSec: bm?.pxAt ? Math.round((Date.now() - bm.pxAt) / 1000) : null, uptimeSec: Math.round(process.uptime()) };
}

function syncSubscriptions(force = false) {
  if (sending || !ws || ws.readyState !== WebSocket.OPEN) return;
  const quoted = wanted();
  // نحدّ الاشتراك بأول 35 عملة رادار + العملات النشطة لتقليل عدد القنوات وتفادي إغلاق الاتصال (1006)
  const priorityRadar = radar.slice(0, 35);
  const recentStudySyms = state.studies.filter(x => Date.now() - x.at < 10 * 60e3).slice(0, 15).map(x => x.symbol);
  const tradeSyms = [...new Set([CFG.btcSymbol, ...priorityRadar, ...quoted, ...recentStudySyms])];
  const quoteSyms = [...new Set([CFG.btcSymbol, ...quoted, ...priorityRadar.slice(0, 15)])];
  const next = new Set([
    ...tradeSyms.map(s => s.toLowerCase() + "@aggTrade"),
    ...quoteSyms.map(s => s.toLowerCase() + "@bookTicker"),
    ...(needWsRadar ? ["!miniTicker@arr"] : [])
  ]);
  const key = [...next].sort().join(",");
  if (!force && key === lastSubKey) return;
  const toAdd = [...next].filter(x => !subscribed.has(x));
  const toRem = [...subscribed].filter(x => !next.has(x));
  let method = "SUBSCRIBE", params = toAdd.slice(0, 20);
  if (!params.length) { method = "UNSUBSCRIBE"; params = toRem.slice(0, 20); }
  if (!params.length) {
    lastSubKey = key;
    return;
  }
  try {
    ws.send(JSON.stringify({ method, params, id: msgId++ }));
  } catch (e) {
    sending = false;
    return;
  }
  for (const x of params) method === "SUBSCRIBE" ? subscribed.add(x) : subscribed.delete(x);
  sending = true;
  setTimeout(() => { sending = false; syncSubscriptions(false); }, 1000);
}

function connect() {
  const socket = new WebSocket(CFG.ws);
  ws = socket;
  socket.onopen = () => {
    socketOpenedAt = Date.now();
    lastMessageAt = socketOpenedAt;
    reconnectDelay = 8000;
    subscribed = new Set();
    lastSubKey = "";
    resetData();
    syncSubscriptions(true);
    log("متصل ببيانات Binance العامة (قراءة فقط)");
  };
  socket.onmessage = ev => {
    try {
      const packet = JSON.parse(ev.data);
      if (packet && packet.code && packet.msg) { log("رفض اشتراك Binance: " + packet.msg); return; }
      const d = packet.data !== undefined ? packet.data : packet;
      if (Array.isArray(d)) {
        lastMessageAt = Date.now();
        ingestTickers(d);
        wsRadarTick(lastMessageAt);
        return;
      }
      if (!d || !d.s) return;
      lastMessageAt = Date.now();
      if (d.e === "aggTrade" || (d.p !== undefined && d.q !== undefined && d.m !== undefined && !d.b)) {
        netStats.trades++;
        onTrade(d.s, +d.p, +d.q, !!d.m, d.T || Date.now());
      } else if (d.b !== undefined && d.a !== undefined) {
        netStats.quotes++;
        onQuote(d.s, +d.b, +d.a);
      }
    } catch (e) { console.error("message:", e.message); }
  };
  socket.onerror = err => {
    const errMsg = err?.message || err?.error?.message || (typeof err === "string" ? err : "");
    console.error("[WS ERROR]", { url: CFG.ws, msg: errMsg, livedMs: socketOpenedAt ? Date.now() - socketOpenedAt : 0, streams: subscribed.size });
  };
  socket.onclose = ev => {
    if (ws !== socket) return;
    const livedMs = socketOpenedAt ? Date.now() - socketOpenedAt : 0;
    const code = ev && ev.code ? ev.code : 0;
    const reason = ev && ev.reason ? String(ev.reason) : "";
    console.error("[WS CLOSE]", {
      code,
      reason: reason || (code === 1006 ? "Abnormal closure (no close frame)" : "none"),
      wasClean: !!(ev && ev.wasClean),
      livedMs,
      lastMsgAgeMs: lastMessageAt ? Date.now() - lastMessageAt : null,
      streams: subscribed.size,
      radarCount: radar.length
    });
    ws = null; resetData();
    const codeInfo = code ? ` (كود ${code})` : "";
    log("انقطعت البيانات" + codeInfo + ": توقف فتح الصفقات");
    // إذا انقطع الاتصال بسرعة خلال أقل من 15 ثانية نزيد فترة الانتظار لتجنب الضغط على الخادم/Binance
    const baseDelay = livedMs > 0 && livedMs < 15000 ? Math.max(reconnectDelay, 12000) : reconnectDelay;
    reconnectDelay = Math.min(baseDelay * 2, 30000);
    setTimeout(connect, baseDelay);
  };
}

let discoverTimer = null, discoverBackoff = 20 * 60e3;
// بديل عن REST عند الحظر: بناء الرادار من بث WebSocket لكل العملات (miniTicker)
let needWsRadar = true, lastWsRadar = 0;
const tickers = new Map();
function ingestTickers(arr) {
  for (const t of arr) if (t && typeof t.s === "string") tickers.set(t.s, { q: +t.q, h: +t.h, l: +t.l });
}
function radarFromTickers() {
  return [...tickers].filter(([s, t]) => /^[A-Z0-9]+USDT$/.test(s) && !EXCLUDED.has(s) && t.q >= CFG.minVolume && t.l > 0 && t.h / t.l - 1 >= CFG.minRange)
    .sort((a, b) => b[1].q - a[1].q).slice(0, CFG.radarSize).map(x => x[0]);
}
function wsRadarTick(now = Date.now()) {
  if (!needWsRadar || now - lastWsRadar < 30e3 || tickers.size < 20) return;
  lastWsRadar = now;
  const list = radarFromTickers();
  if (!list.length) return;
  const changed = list.length !== radar.length || list.some((s, i) => radar[i] !== s);
  radar = list;
  state.radar = list;
  if (changed) {
    lastSubKey = "";
    syncSubscriptions(true);
    log("تم تحديث قائمة الرادار من WebSocket: " + list.length + " عملة");
  }
}
// مسح السوق عبر REST: عند الحظر (418/429/451) نحترم Retry-After ونتوقف عن الطرق، ونستمر على آخر رادار محفوظ
async function discover() {
  clearTimeout(discoverTimer);
  const jitterMs = Math.floor(Math.random() * 5 * 60e3);
  let next = 45 * 60e3 + jitterMs;
  try {
    const isSpot = CFG.rest.includes("api.binance.com") && !CFG.rest.includes("fapi") && !CFG.ws.includes("fstream");
    const endpoint = isSpot ? "/api/v3/ticker/24hr" : "/fapi/v1/ticker/24hr";
    const r = await fetch(CFG.rest + endpoint, { signal: AbortSignal.timeout(10000) });
    if (r.status === 418 || r.status === 429 || r.status === 451) {
      const ra = Number(r.headers.get("retry-after")) * 1000;
      next = Math.min(Math.max(ra > 0 ? ra : discoverBackoff, 60e3), 60 * 60e3) + 5e3 + Math.floor(Math.random() * 15e3);
      discoverBackoff = Math.min(discoverBackoff * 2, 60 * 60e3);
      needWsRadar = true; syncSubscriptions();
      log(r.status === 451
        ? "Binance Futures محجوبة عن موقع السيرفر (451): انقل الاستضافة لمنطقة غير أمريكية. إعادة المحاولة بعد " + Math.round(next / 60e3) + " دقيقة"
        : "Binance حظرت IP السيرفر مؤقتاً لكثرة الطلبات (HTTP " + r.status + "). إيقاف المسح " + Math.round(next / 60e3) + " دقيقة، والبوت يكمل على آخر قائمة رادار (" + radar.length + " عملة)");
    } else {
      if (!r.ok) throw new Error("HTTP " + r.status);
      const list = (await r.json())
        .filter(x => /^[A-Z0-9]+USDT$/.test(x.symbol) && !EXCLUDED.has(x.symbol))
        .filter(x => +x.quoteVolume >= CFG.minVolume && +x.lowPrice > 0 && x.highPrice / x.lowPrice - 1 >= CFG.minRange)
        .sort((a, b) => +b.quoteVolume - +a.quoteVolume)
        .slice(0, CFG.radarSize).map(x => x.symbol);
      if (list.length) { radar = list; state.radar = list; }
      discoverBackoff = 10 * 60e3;
      if (needWsRadar) { needWsRadar = false; tickers.clear(); }
      syncSubscriptions();
    }
  } catch (e) { log("تعذر مسح السوق: " + e.message); next = 2 * 60e3; }
  discoverTimer = setTimeout(discover, next);
}

function tick() {
  if (ws && ws.readyState === WebSocket.OPEN && Date.now() - Math.max(lastMessageAt, socketOpenedAt) > 30e3) {
    log("لا تصل بيانات من Binance منذ 30 ثانية؛ إعادة الاتصال");
    ws.close();
  }
  measure();
  expire();
  followWhales();
  arenaTick();
  wsRadarTick();
  syncSubscriptions();
}

function snapshot() {
  const now = Date.now();
  const btc = btcContext(now);
  const whaleSample = summarizePaperSample(state.history.map(t => ({ closed: !t.partial, netPnlUsd: t.pnl, feesPaidUsd: t.fees || 0, exit_reason: t.reason })));
  return {
    whaleSample,
    btcRef: { symbol: CFG.btcSymbol, price: btc.px ?? null, label: btc.label, movePct: +(btc.movePct * 100).toFixed(2) },
    running: state.running, balance: state.balance, equity: equity(now), unrealized: unrealizedNet(now),
    dayStart: state.dayStart, dailyLocked: !!state.dailyLocked || equity(now) <= state.dayStart - CFG.dailyLossUsd,
    dayPnl: equity(now) - state.dayStart,
    dailyDrawdown: state.dayStart > 0 ? (equity(now) / state.dayStart - 1) * 100 : 0,
    initialBalance: state.initialBalance ?? CFG.initialBalance,
    feed: now - lastMessageAt <= CFG.feedStaleMs,
    closed: state.history.filter(t => !t.partial).length,
    winRate: state.history.filter(t => !t.partial).length ? state.history.filter(t => !t.partial && t.pnl > 0).length / state.history.filter(t => !t.partial).length * 100 : 0,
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
    arena: arenaTable(),
    whales: state.whales, whaleUsd: CFG.whaleUsd, radar: radar.length,
    positions: state.positions.map(p => {
      const q = market.get(p.symbol)?.quote, long = p.side === "LONG";
      const curPx = q ? (long ? q.bid : q.ask) : p.entry;
      const gross = (long ? curPx - p.entry : p.entry - curPx) * p.qty;
      const fees = (p.entry + curPx) * p.qty * CFG.fee;
      const netPnl = gross - fees;
      const roePct = p.margin > 0 ? (netPnl / p.margin) * 100 : 0;
      return { ...p, pnl: netPnl, roePct, stale: !q || Date.now() - q.at > CFG.quoteStaleMs };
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
<div class="f"><div><div class="m">تداول ورقي • Spot • BTC مرجع • اقتناص سريع</div><h2>Whale Radar V18.2 🐋</h2></div><div class="f" style="gap:6px"><span id="btcRef" class="pill">BTC: —</span><span id="feed" class="pill">جارٍ الاتصال</span></div></div>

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
 <div class="h">🏆 بطولة الاستراتيجيات</div><div class="box" id="arena"></div>
 <div class="m" style="margin:8px 4px">صفقات تجريبية لا تلمس رصيدك. لا تحكم قبل 100 صفقة لكل استراتيجية، ولا تغير الإعدادات أثناء البطولة.</div>
 <a class="btn" href="/api/arena.csv">تحميل نتائج البطولة</a>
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
 <div class="h">التحكم</div><button id="toggle" class="primary">إيقاف</button><button id="kill" class="danger">طوارئ: إغلاق الكل</button><button id="logout">تسجيل الخروج</button><button id="resetLab" class="danger">مسح المختبر والبطولة والحيتان</button>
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
const whale=w=>row(w.symbol,new Date(w.at).toLocaleTimeString("en-GB").slice(0,5)+" • "+(w.tier||"")+(w.burstUsd?" • اندفاع "+usd(w.burstUsd,0):"")+" • "+w.status+(w.absorbed?" • 🧽 امتصاص":""),usd(w.usd,0),w.side==="BUY"?"g":"r",w.side==="BUY"?"شراء":"بيع");
document.querySelectorAll("nav button").forEach(b=>b.onclick=()=>{
 document.querySelectorAll("nav button,.page").forEach(x=>x.classList.remove("sel"));
 b.classList.add("sel");$(b.dataset.p).classList.add("sel");scrollTo(0,0)});
async function act(path,body){
 const r=await fetch("/api/"+path,{method:"POST",body:body?JSON.stringify(body):undefined});
 const d=await r.json().catch(()=>({}));
 if(r.status===401)alert("أضف ADMIN_TOKEN في Render، ثم سجّل الدخول من جديد");
 else if(!r.ok)alert(d.error||"تعذر التنفيذ");
 refresh();return r.ok}
const FIELDS=[
  ["stopUsd","سقف وقف الخسارة $"],
  ["targetUsd","هدف ربح استراتيجيات البطولة A–G فقط $"],
  ["tp1Pct","نسبة إغلاق هدف 1 %"],
  ["tp1R","مضاعف هدف 1 (R)"],
  ["tp2R","مضاعف هدف 2 (R)"],
  ["trailMult","مضاعف الوقف المتحرك"],
  ["marginUsd","مبلغ الصفقة $"],
  ["leverage1","رافعة الصفقة الأولى"],
  ["leverage2","رافعة بقية الصفقات"],
  ["maxPositions","أقصى صفقات مفتوحة"],
  ["dailyLossUsd","حد الخسارة اليومي $"],
  ["whaleUsd","حد الحوت $"],
  ["dominancePct","نسبة سيطرة الحوت %"],
  ["holdMin","أقصى مدة للصفقة (دقيقة)"]
];
let formReady=false;
function buildForm(values){
 if(formReady)return;formReady=true;
 $("form").replaceChildren(...FIELDS.map(([k,label])=>{const r=el("div","row f"),i=el("input");i.id="s_"+k;i.type="number";i.inputMode="decimal";i.step="any";i.value=values[k];i.style.cssText="width:120px;margin:0;padding:8px";r.append(el("div","",label),i);return r}))}
$("saveSettings").onclick=async()=>{const body={};for(const [k] of FIELDS){const v=$("s_"+k).value;if(v!=="")body[k]=Number(v)}
 if(await act("settings",body)){formReady=false;alert("تم الحفظ");refresh()}};
$("toggle").onclick=()=>act("toggle");
$("resetLab").onclick=async()=>{if(!confirm("مسح كل بيانات المختبر والبطولة وقائمة الحيتان؟ (الرصيد والصفقات لا تتأثر)"))return;await act("reset-lab")};
$("logout").onclick=async()=>{await fetch("/logout",{method:"POST"});location.reload()};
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
 if(d.btcRef){$("btcRef").textContent="BTC "+d.btcRef.label;$("btcRef").className="pill"+(d.btcRef.movePct>0.03?" on":"");}
 const diff=d.balance-d.initialBalance;
 $("bal").textContent=usd(d.balance);
 $("diff").textContent=signed(diff)+" منذ البداية";$("diff").className="m n "+(diff>0?"g":diff<0?"r":"");
 chart(d.balance,d.history);
 $("equityLine").textContent="حقوق الحساب: "+usd(d.equity)+" • اليوم "+signed(d.dayPnl)+(d.dailyLocked?" • 🔒 مقفول لبلوغ الحد اليومي":"");
 for(const [id,a] of [["line","stroke"],["area","fill"]])$(id).setAttribute(a,diff<0?"#ff5c7a":"#2ee6a6");
 $("min").textContent=usd(d.whaleUsd,0)+" خلال دقيقة";$("radar").textContent="يراقب "+d.radar+" عملة";
 const none="بانتظار تدفق "+usd(d.whaleUsd,0)+" خلال دقيقة";
 fill("latest",d.whales.slice(0,3).map(whale),none);fill("whales",d.whales.map(whale),none);
 fill("open",d.positions.map(p=>{
   const stages=[];
   if(p.tp1Hit)stages.push("TP1✓");
   if(p.trailing)stages.push("وقف متحرك");
   if(p.exitPending)stages.push("بانتظار سعر حديث");
   const roeStr=(typeof p.roePct==="number"&&Number.isFinite(p.roePct))?" ("+(p.roePct>0?"+":"")+p.roePct.toFixed(1)+"% ROE)":"";
   const info=(p.side==="LONG"?"شراء":"بيع")+(p.leverage?" "+p.leverage+"x":"")+" • دخول "+Number(p.entry.toPrecision(6))+(stages.length?" • "+stages.join(" • "):"");
   return row(p.symbol,info,signed(p.pnl)+roeStr,p.pnl>0?"g":p.pnl<0?"r":"");
 }),"لا توجد صفقات مفتوحة");
 fill("arena",d.arena.map(x=>{const r=el("div","row f"),a=el("div"),v=el("div");v.style.textAlign="left";
  a.append(el("b","",x.name),el("div","m",x.n+" صفقة • فوز "+Math.round(x.win*100)+"% • مفتوحة "+x.open+(x.n<100?" • عينة قليلة":"")));
  v.append(el("b","n "+(x.pnl>0?"g":x.pnl<0?"r":""),signed(x.pnl)),el("div","m","متوسط "+signed(x.avg)),el("div","m","شراء فقط "+signed(x.longPnl)));r.append(a,v);return r}),"—");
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
const ICON = Buffer.from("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r1/pHR0f7eul/zGg02/sb6xtra+uLS4uLi4sLi8vLiwnq11j8+PDExMjIyMtDX6O2pVqu8+4aG942O7d3ZPzIyODQ83FfrrTVatcbw8OjE4MDB3RO37dx1cOd4Z3/fYK02tnd8546d23fu2rk9P3r7u+8a27t9dHS83qxX282e3r7G7kPj+8Z27d2948iu3YP9tf7h0Z27d9+4b8/+o3v27+kfGKw361W+3+8dHB3ft33nnqO7d3L+3zsy3NvbqFf6+nsGx8b3jw/vGRgaGh4ZGxsbGh4aHx0aGx/Yt29k9+7de3fv2rVr987duw4eOrTz0PZtO3bu2nP3wSP7bt17ZPeuXYcPHzp8+J5duw7t3Ll965atW7ft2rlj29ZtO7btuHHbju27du3YsWPH9h27duy4Ydu2bdv27Nq+fcvWrdu37bh5287tO7Zt27Zj+44d23Zs27Ftx44d22/YdsMNO3Zs377txg07Nm/fsW3Hzh07bty6bfv27du2bd++fdv2HTu2bd22dffOnTv37t179+69e+/evXvv3rv377/3/v333nv33nv3/v333nv3/v333nv3/v333/vf/v3v//7vf//3f//3f/8Pf/9///d//w///v///v///v8H4+3x5iE2B9oAAAAASUVORK5CYII=", "base64");
const MANIFEST = JSON.stringify({ name: "Whale Radar", short_name: "Whale", start_url: "/", display: "standalone",
  background_color: "#07090f", theme_color: "#07090f", icons: [{ src: "/icon.png", sizes: "192x192", type: "image/png" }] });
const HEAD = `<link rel="manifest" href="/manifest.json" crossorigin="use-credentials"><link rel="apple-touch-icon" href="/icon.png">
<meta name="apple-mobile-web-app-capable" content="yes"><meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="apple-mobile-web-app-title" content="Whale">`;
const crypto = require("crypto");
const SESSION_MS = 30 * 24 * 3600e3;
const sign = ts => crypto.createHmac("sha256", CFG.token).update("whale-session:" + ts).digest("hex");
const session = () => { const ts = Date.now(); return ts + "." + sign(ts); };
const clientIp = req => String(req.headers["x-forwarded-for"] || "").split(",")[0].trim() || req.socket.remoteAddress || "?";
const same = (x, y) => { const a = Buffer.from(x), b = Buffer.from(y); return a.length === b.length && crypto.timingSafeEqual(a, b); };
const attempts = new Map(); // ip -> { fails, lockedUntil }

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
    const now = Date.now(), ip = clientIp(req), a = attempts.get(ip) || { fails: 0, lockedUntil: 0 };
    if (attempts.size > 1000) for (const [k, v] of attempts) if (v.lockedUntil < now && !v.fails) attempts.delete(k);
    if (now < a.lockedUntil) return send(429, "text/html", LOGIN("محاولات كثيرة، انتظر 15 دقيقة"));
    if (!same(new URLSearchParams(body).get("password") || "", CFG.token)) {
      if (++a.fails >= 5) { a.fails = 0; a.lockedUntil = now + 15 * 60e3; }
      attempts.set(ip, a);
      return send(401, "text/html", LOGIN("كلمة السر غير صحيحة"));
    }
    attempts.delete(ip);
    const secure = req.headers["x-forwarded-proto"] === "https" ? "; Secure" : "";
    res.writeHead(303, { Location: "/", "Set-Cookie": "wr=" + session() + "; Path=/; HttpOnly; SameSite=Strict; Max-Age=" + SESSION_MS / 1000 + secure });
    res.end();
  });
}

function authorized(req) {
  if (!CFG.token) return false;
  const m = /(?:^|;\s*)wr=(\d+)\.([a-f0-9]+)/.exec(req.headers.cookie || "");
  if (!m) return false;
  const age = Date.now() - Number(m[1]);
  return age >= 0 && age < SESSION_MS && same(m[2], sign(m[1]));
}

function handler(req, res) {
  const p = req.url.split("?")[0];
  const send = (code, type, body) => { res.writeHead(code, {
    "Content-Type": type + "; charset=utf-8", "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer"
  }); res.end(body); };
  const json = (code, o) => send(code, "application/json", JSON.stringify(o));
  if ((req.method === "GET" || req.method === "HEAD") && p === "/health") return json(200, { ok: true, feed: Date.now() - lastMessageAt <= CFG.feedStaleMs, version: V18.version, paperOnly: V18.paperOnly, ...diag() });
  if (!CFG.token && (p === "/" || p.startsWith("/api/"))) {
    return json(503, { ok: false, error: "الخادم مغلق لحماية البيانات. اضبط ADMIN_TOKEN قبل فتح لوحة التحكم." });
  }
  if (req.method === "GET" && p === "/icon.png") { res.writeHead(200, { "Content-Type": "image/png" }); return res.end(ICON); }
  if (req.method === "GET" && p === "/manifest.json") return send(200, "application/manifest+json", MANIFEST);
  if (req.method === "POST" && p === "/login" && CFG.token) return login(req, res, send);
  if (req.method === "POST" && p === "/logout") {
    res.writeHead(200, { "Content-Type": "application/json", "Set-Cookie": "wr=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0" });
    return res.end('{"ok":true}');
  }
  if (CFG.token && !authorized(req)) return p === "/" ? send(200, "text/html", LOGIN("")) : json(401, { ok: false });
  if (req.method === "GET" && p === "/") return send(200, "text/html", HTML.replace("<title>", HEAD + "<title>"));
  if (req.method === "GET" && p === "/api/state") return json(200, snapshot());
  if (req.method === "GET" && p === "/api/trades.csv") {
    const cols = ["symbol","side","partial","entry","exit","notional","leverage","fees","pnl","reason","cfgv","score","usd","dominance","trend","spreadPct","openedAt","closedAt"];
    return send(200, "text/csv", "\uFEFF" + [cols.join(","), ...state.history.map(t => cols.map(c => t[c] ?? t.why?.[c] ?? "").join(","))].join("\n"));
  }
  if (req.method === "GET" && p === "/api/arena.csv") {
    const cols = ["strategy","symbol","side","pnl","reason","cfgv","openedAt","closedAt"];
    return send(200, "text/csv", "\uFEFF" + [cols.join(","), ...state.arena.trades.map(t => cols.map(c => t[c]).join(","))].join("\n"));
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
  if (req.method === "POST" && p === "/api/reset-lab") {
    if (!authorized(req)) return json(401, { ok: false });
    for (const m of market.values()) m.seen = {};
    arenaPending = []; pending = [];
    Object.assign(state, { whales: [], studies: [], arena: { seen: {}, pos: [], stats: {}, trades: [] } });
    log("تم مسح بيانات المختبر والبطولة والحيتان");
    save(); saveRemoteSoon();
    return json(200, { ok: true });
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
  if (typeof WebSocket === "undefined") { console.error("يحتاج Node.js 22 أو أحدث"); process.exit(1); }
  (async () => {
  load();
  await loadRemote();
  if (state.settings) applySettings(state.settings);
  http.createServer((req, res) => { try { handler(req, res); } catch (e) { console.error("handler:", e.stack || e.message); if (!res.headersSent) { res.writeHead(500); } res.end(); } }).listen(CFG.port, "0.0.0.0", () => log("V18.2 يعمل على المنفذ " + CFG.port + " | تداول ورقي فقط"));
  connect();
  if (Array.isArray(state.radar)) radar = state.radar.filter(x => typeof x === "string" && !EXCLUDED.has(x)).slice(0, CFG.radarSize);
  discoverTimer = setTimeout(discover, 30e3);
  setInterval(() => { try { tick(); } catch (e) { console.error("tick:", e.stack || e.message); } }, 1000);
  setInterval(save, 60e3);
  process.on("uncaughtException", e => console.error("uncaught:", e.stack || e.message));
  process.on("unhandledRejection", e => console.error("unhandled:", e && e.message || e));
  process.on("SIGINT", async () => { save(); await saveRemote(); process.exit(0); });
  process.on("SIGTERM", async () => { save(); await saveRemote(); process.exit(0); });
  setInterval(saveRemote, 5 * 60e3);
  })();
}


// ===== وحدة سلوك الحوت والتنفيذ الورقي المتكاملة (Whale Intent & Paper Execution) =====
const WHALE_CONFIG = {
  whaleFlowMult: 2.0,
  minMoveAtrMult: 0.45,
  maxAdverseWickRatio: 0.5,
  warmupFlowSamples: 1,
  partialTpPct: 0.012,
  partialSizeRatio: 0.5,
  trailAfterTpPct: 0.006,
  flowDecayRatio: 0.5,
  useDecimalRates: true
};

function normalizeRate(rateValue, useDecimalRates = true) {
  if (typeof rateValue !== "number" || Number.isNaN(rateValue)) return 0;
  return useDecimalRates ? rateValue : rateValue / 100;
}

function evaluateWhaleEntry({
  side,
  flowUsd,
  avgFlowUsd,
  moveInDirectionAbs,
  atrAbs,
  adverseWickAbs = 0,
  cfg = WHALE_CONFIG
}) {
  const normalizedSide = side === "SHORT" ? "SHORT" : "LONG";
  const hasWhaleFlow =
    typeof avgFlowUsd === "number" &&
    avgFlowUsd > 0 &&
    typeof flowUsd === "number" &&
    flowUsd >= avgFlowUsd * cfg.whaleFlowMult;

  const hasRealMove =
    typeof atrAbs === "number" &&
    atrAbs > 0 &&
    typeof moveInDirectionAbs === "number" &&
    moveInDirectionAbs >= atrAbs * cfg.minMoveAtrMult;

  const noHeavyRejection =
    typeof adverseWickAbs === "number" &&
    adverseWickAbs <= (moveInDirectionAbs || 0) * cfg.maxAdverseWickRatio;

  if (hasWhaleFlow && hasRealMove && noHeavyRejection) {
    return {
      allowEntry: true,
      whale_intent:
        normalizedSide === "LONG" ? "whale_breakout_long" : "whale_breakout_short",
      peakFlowUsd: flowUsd
    };
  }

  return {
    allowEntry: false,
    whale_intent: null,
    peakFlowUsd: flowUsd || 0
  };
}

function createPaperTrade({
  id,
  symbol,
  side,
  entryPrice,
  size,
  whale_intent,
  initialFlowUsd = 0,
  feesPaidUsd = 0,
  slippageCostUsd = 0
}) {
  return {
    id,
    symbol,
    side: side === "SHORT" ? "SHORT" : "LONG",
    entryPrice,
    initialSize: size,
    remainingSize: size,
    whale_intent: whale_intent || "standard_entry",
    entryFlowUsd: initialFlowUsd,
    peakFlowUsd: initialFlowUsd,
    flowUpdatesCount: 0,
    partialTaken: false,
    trailingActive: false,
    bestPriceAfterTp: entryPrice,
    maxUnrealizedPct: 0,
    realizedPnlUsd: 0,
    feesPaidUsd,
    slippageCostUsd,
    exit_reason: null,
    gaveBackProfit: false,
    closed: false
  };
}

function evaluateWhaleExit({
  pos,
  currentPrice,
  currentFlowUsd = 0,
  unrealizedPnlPct,
  cfg = WHALE_CONFIG
}) {
  if (!pos || pos.closed) {
    return { action: "HOLD", closeRatio: 0, exit_reason: null };
  }

  const pnlPct = normalizeRate(unrealizedPnlPct ?? 0, cfg.useDecimalRates);
  const partialTpTarget = normalizeRate(cfg.partialTpPct, cfg.useDecimalRates);
  const trailDistance = normalizeRate(cfg.trailAfterTpPct, cfg.useDecimalRates);

  pos.flowUpdatesCount = (pos.flowUpdatesCount || 0) + 1;
  pos.maxUnrealizedPct = Math.max(pos.maxUnrealizedPct ?? pnlPct, pnlPct);

  if (!pos.partialTaken && pnlPct >= partialTpTarget) {
    pos.partialTaken = true;
    pos.trailingActive = true;
    pos.bestPriceAfterTp = currentPrice;

    return {
      action: "PARTIAL_CLOSE",
      closeRatio: cfg.partialSizeRatio,
      exit_reason: "partial_tp"
    };
  }

  if (pos.trailingActive && pos.remainingSize > 0) {
    if (pos.side === "LONG") {
      pos.bestPriceAfterTp = Math.max(pos.bestPriceAfterTp ?? currentPrice, currentPrice);
      const trailStopPrice = pos.bestPriceAfterTp * (1 - trailDistance);
      if (currentPrice <= trailStopPrice) {
        return {
          action: "FULL_CLOSE",
          closeRatio: 1,
          exit_reason: "trail_stop"
        };
      }
    } else {
      pos.bestPriceAfterTp = Math.min(pos.bestPriceAfterTp ?? currentPrice, currentPrice);
      const trailStopPrice = pos.bestPriceAfterTp * (1 + trailDistance);
      if (currentPrice >= trailStopPrice) {
        return {
          action: "FULL_CLOSE",
          closeRatio: 1,
          exit_reason: "trail_stop"
        };
      }
    }
  }

  const warmupDone = pos.flowUpdatesCount > (cfg.warmupFlowSamples ?? 1);
  if (warmupDone && typeof currentFlowUsd === "number") {
    pos.peakFlowUsd = Math.max(pos.peakFlowUsd || 0, currentFlowUsd);
    const flowDecayed =
      pos.peakFlowUsd > 0 && currentFlowUsd <= pos.peakFlowUsd * cfg.flowDecayRatio;

    if (flowDecayed) {
      return {
        action: "FULL_CLOSE",
        closeRatio: 1,
        exit_reason: "flow_decay"
      };
    }
  } else if (typeof currentFlowUsd === "number") {
    pos.peakFlowUsd = Math.max(pos.peakFlowUsd || 0, currentFlowUsd);
  }

  return {
    action: "HOLD",
    closeRatio: 0,
    exit_reason: null
  };
}

function applyExitDecision(pos, decision, { closedSegmentGrossPnlUsd = 0, extraFeesUsd = 0, extraSlippageUsd = 0 }) {
  if (!pos || !decision || decision.action === "HOLD") return pos;

  pos.realizedPnlUsd = (pos.realizedPnlUsd || 0) + closedSegmentGrossPnlUsd;
  pos.feesPaidUsd = (pos.feesPaidUsd || 0) + extraFeesUsd;
  pos.slippageCostUsd = (pos.slippageCostUsd || 0) + extraSlippageUsd;

  if (decision.action === "PARTIAL_CLOSE") {
    const ratio = Math.min(Math.max(decision.closeRatio || 0, 0), 1);
    pos.remainingSize = Math.max(0, (pos.remainingSize || 0) * (1 - ratio));
    if (!pos.exit_reason) {
      pos.exit_reason = decision.exit_reason || "partial_tp";
    }
  } else if (decision.action === "FULL_CLOSE") {
    pos.remainingSize = 0;
    pos.closed = true;
    pos.exit_reason = decision.exit_reason || pos.exit_reason || "full_close";

    const netPnlUsd =
      pos.realizedPnlUsd - (pos.feesPaidUsd || 0) - (pos.slippageCostUsd || 0);
    const wasProfitable = (pos.maxUnrealizedPct || 0) > 0;
    pos.gaveBackProfit = wasProfitable && netPnlUsd < 0;
    pos.netPnlUsd = netPnlUsd;
  }

  return pos;
}

function summarizePaperSample(trades) {
  const closedTrades = (trades || []).filter((t) => t.closed);
  const totalTrades = closedTrades.length;

  let netPnlUsd = 0;
  let totalFeesUsd = 0;
  let totalSlippageUsd = 0;
  let profitableBeforeCount = 0;
  let gaveBackCount = 0;
  const exitBreakdown = {};

  for (const t of closedTrades) {
    const tradeNet =
      typeof t.netPnlUsd === "number"
        ? t.netPnlUsd
        : (t.realizedPnlUsd || 0) - (t.feesPaidUsd || 0) - (t.slippageCostUsd || 0);

    netPnlUsd += tradeNet;
    totalFeesUsd += t.feesPaidUsd || 0;
    totalSlippageUsd += t.slippageCostUsd || 0;

    if ((t.maxUnrealizedPct || 0) > 0) {
      profitableBeforeCount += 1;
      if (t.gaveBackProfit) {
        gaveBackCount += 1;
      }
    }

    const reason = t.exit_reason || "unknown";
    if (!exitBreakdown[reason]) {
      exitBreakdown[reason] = { count: 0, netPnlUsd: 0 };
    }
    exitBreakdown[reason].count += 1;
    exitBreakdown[reason].netPnlUsd += tradeNet;
  }

  const giveBackRate =
    profitableBeforeCount > 0 ? gaveBackCount / profitableBeforeCount : 0;

  return {
    closedTradesCount: totalTrades,
    netPnlAfterCostsUsd: netPnlUsd,
    totalFeesUsd,
    totalSlippageUsd,
    giveBackRate,
    gaveBackCount,
    profitableBeforeCount,
    exitBreakdown
  };
}

module.exports = {
  learning, normalizeState, load, discover, ingestTickers, radarFromTickers, wsRadarTick, setNeedWsRadar: v => { needWsRadar = v; }, getRadar: () => radar,
  WHALE_CONFIG, evaluateWhaleEntry, createPaperTrade, evaluateWhaleExit, applyExitDecision, summarizePaperSample, V18, arenaTick, arenaTable, arenaOpen, arenaClose, arenaQuote, applySettings, currentSettings, loadRemote, saveRemote, DB, triggerPrice, planTargets, CFG, state, market, onTrade, onQuote, followWhales, expire, measure, verdict, wanted, open, close, closePartial, checkExit, equity, unrealizedNet, handler, setFeed: t => { lastMessageAt = t; } };
