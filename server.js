// GROK WHALE RADAR 24/7 — V4.4 FIXED (Live + CoinGecko Fallback + Safe Sim)
// Node.js 20+ (Render). Paper trading only; no Binance orders are ever sent.

"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = Number(process.env.PORT || 3000);
const STATE_FILE = path.join(__dirname, "state.json");
const BINANCE_BASES = [
  "https://data-api.binance.vision",
  "https://api.binance.com",
  "https://api1.binance.com",
  "https://api2.binance.com",
  "https://api3.binance.com"
];
const COINGECKO_IDS = {
  BTCUSDT: "bitcoin",
  ETHUSDT: "ethereum",
  SOLUSDT: "solana",
  AVAXUSDT: "avalanche-2",
  XRPUSDT: "ripple",
  DOGEUSDT: "dogecoin",
  SUIUSDT: "sui"
};
const REST_TIMEOUT = 2200;
const PRICE_STALE_MS = 25000;
const CORE = ["BTCUSDT","ETHUSDT","SOLUSDT","AVAXUSDT","XRPUSDT","DOGEUSDT","SUIUSDT"];
const BASE = {BTCUSDT:92450,ETHUSDT:3320,SOLUSDT:214,AVAXUSDT:42.5,XRPUSDT:2.45,DOGEUSDT:.41,SUIUSDT:4.25};
const MAX_DISCOVERED = 10;
const DISCOVERY_TTL = 20 * 60 * 1000;
const FOCUS_TTL = 10 * 60 * 1000;

const state = {
  balance:100, initialBalance:100, botRunning:true, mode:"whale_focus",
  activeSymbol:"BTCUSDT", focusedWhale:null, prices:{...BASE}, priceTimes:{},
  ticks:{}, whaleSignals:{}, whaleAlerts:[], positions:[], logs:[],
  tradeHistory:[], wins:0, totalClosed:0,
  params:{sizePct:20,conf:62,sl:.8,tp:1.6},
  lastTradeAt:0, lastMarketScanAt:null,
  serverStartedAt:new Date().toISOString()
};

const discovered = new Map();
let ws = null, wsConnected = false, wsLastMessageAt = 0, wsRetryTimer = null;
let wsSymbolsKey = "", scanBusy = false, whaleCursor = 0;
let lastRestOkAt = 0, lastExternalPriceOkAt = 0, priceSourceLabel = "محاكاة آمنة";
let lastRestError = "", lastScanError = "", fallbackModeActive = false;
let lastGoodTickers = [], lastGoodTickerAt = 0;
let lastFallbackWarn = "", lastFallbackWarnAt = 0;

function log(agent,msg) {
  state.logs.unshift({agent,msg,time:new Date().toISOString()});
  state.logs = state.logs.slice(0,90);
  console.log("[" + agent + "] " + msg);
}

function saveState() {
  try {
    const data = {...state, ticks:Object.fromEntries(Object.entries(state.ticks).map(([k,v])=>[k,(v||[]).slice(-40)]))};
    fs.writeFileSync(STATE_FILE,JSON.stringify(data,null,2));
  } catch(e) { console.error("state save:",e.message); }
}

function loadState() {
  try {
    if (!fs.existsSync(STATE_FILE)) return;
    const old = JSON.parse(fs.readFileSync(STATE_FILE,"utf8"));
    for (const key of ["balance","initialBalance","botRunning","mode","activeSymbol","focusedWhale","prices","ticks","whaleSignals","whaleAlerts","positions","logs","tradeHistory","wins","totalClosed","params","lastTradeAt"]) {
      if (old[key] !== undefined) state[key] = old[key];
    }
    state.prices = {...BASE,...(state.prices||{})};
    state.ticks = state.ticks || {};
    state.whaleSignals = state.whaleSignals || {};
    state.positions = Array.isArray(state.positions) ? state.positions : [];
    state.tradeHistory = Array.isArray(state.tradeHistory) ? state.tradeHistory : [];
    state.logs = Array.isArray(state.logs) ? state.logs : [];
    state.whaleAlerts = Array.isArray(state.whaleAlerts) ? state.whaleAlerts : [];
    log("SYSTEM","تمت استعادة الحالة المحفوظة");
  } catch(e) { console.error("state load:",e.message); }
}

function ensureSymbol(sym) {
  if (!state.ticks[sym]) state.ticks[sym] = [];
  if (!(sym in state.whaleSignals)) state.whaleSignals[sym] = null;
  if (!(sym in state.prices) || !Number(state.prices[sym])) state.prices[sym] = BASE[sym] || 1;
}

function activeSymbols() {
  const now = Date.now();
  for (const [s,v] of discovered) {
    if (now-v.lastSeenAt > DISCOVERY_TTL && !state.positions.some(p=>p.symbol===s)) discovered.delete(s);
  }
  const set = new Set([...CORE,...discovered.keys()]);
  if (state.focusedWhale && state.focusedWhale.symbol) set.add(state.focusedWhale.symbol);
  for (const p of state.positions) set.add(p.symbol);
  return [...set];
}

async function fetchJson(endpointPath, timeout=REST_TIMEOUT) {
  let lastErr = null;
  for (const base of BINANCE_BASES) {
    const controller = new AbortController();
    const timer = setTimeout(()=>controller.abort(),timeout);
    try {
      const r = await fetch(base+endpointPath,{
        signal:controller.signal,
        headers:{"Accept":"application/json","User-Agent":"Mozilla/5.0"}
      });
      if (!r.ok) throw new Error("HTTP "+r.status+" ("+base+")");
      const data = await r.json();
      lastRestOkAt = Date.now();
      lastExternalPriceOkAt = Date.now();
      priceSourceLabel = "Binance مباشر";
      lastRestError = "";
      fallbackModeActive = false;
      return data;
    } catch(e) {
      lastErr = e.name==="AbortError" ? "انتهت مهلة الاتصال ("+base+")" : e.message;
    } finally {
      clearTimeout(timer);
    }
  }
  lastRestError = lastErr || "تعذر الوصول إلى نقاط Binance";
  fallbackModeActive = true;
  const now = Date.now();
  if (lastRestError !== lastFallbackWarn || now - lastFallbackWarnAt > 5 * 60 * 1000) {
    lastFallbackWarn = lastRestError;
    lastFallbackWarnAt = now;
    console.warn("REST fallback:", lastRestError);
  }
  throw new Error(lastRestError);
}

async function fetchCoinGeckoPrices(syms) {
  const mapped = syms.map(s => ({ s, id: COINGECKO_IDS[s] })).filter(x => x.id);
  if (!mapped.length) return new Map();

  const idsParam = [...new Set(mapped.map(x => x.id))].join(",");
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 3500);
  try {
    const url = "https://api.coingecko.com/api/v3/simple/price?ids=" + encodeURIComponent(idsParam) + "&vs_currencies=usd";
    const r = await fetch(url, {
      signal: controller.signal,
      headers: { "Accept": "application/json", "User-Agent": "Mozilla/5.0" }
    });
    if (!r.ok) throw new Error("CoinGecko HTTP " + r.status);
    const data = await r.json();
    const out = new Map();
    for (const item of mapped) {
      const usd = data && data[item.id] && Number(data[item.id].usd);
      if (Number.isFinite(usd) && usd > 0) out.set(item.s, usd);
    }
    if (out.size > 0) {
      lastExternalPriceOkAt = Date.now();
      priceSourceLabel = "CoinGecko حقيقي";
    }
    return out;
  } finally {
    clearTimeout(timer);
  }
}

function pushPrice(sym,price) {
  const n = Number(price);
  if (!Number.isFinite(n) || n<=0) return;
  ensureSymbol(sym);
  state.prices[sym] = n;
  state.priceTimes[sym] = Date.now();
  const arr = state.ticks[sym];
  arr.push({p:n,t:Date.now()});
  if (arr.length>120) arr.splice(0,arr.length-120);
  checkPositions();
}

function stepSimulatedPrice(sym) {
  ensureSymbol(sym);
  const prev = Number(state.prices[sym] || BASE[sym] || 1);
  const anchor = Number(BASE[sym] || prev);
  // حركة مضبوطة (±0.12%) مع إرجاع لطيف نحو السعر المرجعي لمنع الهبوط المتطرف
  const meanRevert = ((anchor - prev) / Math.max(anchor, 1e-9)) * 0.08;
  const shock = (Math.random() - 0.5) * 0.0024 + meanRevert;
  let next = prev * (1 + shock);
  const minBound = anchor * 0.85;
  const maxBound = anchor * 1.15;
  next = Math.max(minBound, Math.min(maxBound, next));
  const dec = prev >= 1000 ? 2 : prev >= 1 ? 3 : 5;
  pushPrice(sym, +next.toFixed(dec));
}

function connectWebSocket() {
  if (typeof WebSocket === "undefined") {
    wsConnected=false;
    return;
  }
  if (fallbackModeActive) {
    wsConnected=false;
    return;
  }

  const syms = activeSymbols();
  const key = syms.slice().sort().join(",");
  if (ws && wsSymbolsKey===key && (ws.readyState===WebSocket.OPEN || ws.readyState===WebSocket.CONNECTING)) return;
  if (ws) { try { ws.close(); } catch(_){} }

  wsSymbolsKey=key;
  const streams=syms.map(s=>s.toLowerCase()+"@trade").join("/");

  try {
    ws = new WebSocket("wss://stream.binance.com:9443/stream?streams="+streams);
    ws.onopen=()=>{ wsConnected=true; priceSourceLabel="Binance WebSocket"; log("FEED","تم الاتصال المباشر بـ Binance WebSocket"); };

    ws.onmessage=(ev)=>{
      try {
        const packet=JSON.parse(ev.data);
        const d=packet.data || packet;
        if (d && d.s && d.p) {
          pushPrice(d.s,Number(d.p));
          wsLastMessageAt=Date.now();
        }
      } catch(e) { console.warn("WS parse:",e.message); }
    };

    ws.onerror=()=>{ wsConnected=false; };

    ws.onclose=()=>{
      wsConnected=false;
      if (!wsRetryTimer && !fallbackModeActive) {
        wsRetryTimer=setTimeout(()=>{
          wsRetryTimer=null;
          connectWebSocket();
        },15000);
      }
    };
  } catch(e) {
    wsConnected=false;
  }
}

async function pollRestPrices() {
  const syms = activeSymbols();
  try {
    const list=await fetchJson("/api/v3/ticker/price");
    if (!Array.isArray(list)) throw new Error("استجابة أسعار غير صالحة");
    const map=new Map(list.map(x=>[x.symbol,Number(x.price)]));
    for (const s of syms) {
      if (map.has(s)) pushPrice(s,map.get(s));
      else stepSimulatedPrice(s);
    }
  } catch(e) {
    try {
      const cgMap = await fetchCoinGeckoPrices(syms);
      if (cgMap.size > 0) {
        for (const s of syms) {
          if (cgMap.has(s)) {
            const dec = cgMap.get(s) >= 1000 ? 2 : cgMap.get(s) >= 1 ? 3 : 5;
            pushPrice(s, +cgMap.get(s).toFixed(dec));
          } else {
            stepSimulatedPrice(s);
          }
        }
        return;
      }
    } catch(_) {}

    priceSourceLabel = "محاكاة آمنة";
    for (const s of syms) {
      stepSimulatedPrice(s);
    }
  }
}

function applyMarketCandidates(list, fromCache = false) {
  const core=new Set(CORE);
  const stable=new Set(["USDCUSDT","FDUSDUSDT","TUSDUSDT","BUSDUSDT","USDPUSDT","EURUSDT"]);
  const candidates=[];

  for (const x of list) {
    const s=x.symbol||"";
    if (!s.endsWith("USDT")||core.has(s)||stable.has(s)||/(UP|DOWN|BULL|BEAR)USDT$/.test(s)) continue;

    const vol=Number(x.quoteVolume||0);
    const change=Math.abs(Number(x.priceChangePercent||0));
    const price=Number(x.lastPrice||0);
    const count=Number(x.count||0);

    if (price>0 && vol>=1000000 && (change>=1.8||count>=15000)) {
      candidates.push({
        s,vol,change,raw:Number(x.priceChangePercent||0),price,count,
        score:(change*1.4+Math.log10(Math.max(count,10)))*Math.log10(Math.max(vol,10))
      });
    }
  }

  candidates.sort((a,b)=>b.score-a.score);
  const now=Date.now();

  for (const c of candidates.slice(0,MAX_DISCOVERED)) {
    const reason="حركة "+(c.raw>=0?"+":"")+c.raw.toFixed(1)+"% | سيولة 24س $"+(c.vol/1e6).toFixed(1)+"M"+(fromCache?" (ذاكرة)":"");
    discovered.set(c.s,{
      lastSeenAt:now,
      reason,
      quoteVolume24h:Math.round(c.vol),
      priceChangePct24h:+c.raw.toFixed(2)
    });
    ensureSymbol(c.s);
    if (!state.priceTimes[c.s]) pushPrice(c.s,c.price);
  }
}

async function scanMarket() {
  if (scanBusy) return;
  scanBusy=true;

  try {
    const list=await fetchJson("/api/v3/ticker/24hr");
    if (!Array.isArray(list)) throw new Error("استجابة مسح غير صالحة");
    lastGoodTickers = list;
    lastGoodTickerAt = Date.now();
    applyMarketCandidates(list, false);
    state.lastMarketScanAt=new Date().toISOString();
    lastScanError="";
    connectWebSocket();
  } catch(e) {
    lastScanError=e.message;
    if (lastGoodTickers.length > 0 && Date.now() - lastGoodTickerAt < 30 * 60 * 1000) {
      applyMarketCandidates(lastGoodTickers, true);
    }
    state.lastMarketScanAt=new Date().toISOString();
  } finally {
    scanBusy=false;
  }
}

function buildFallbackWhaleSignal(sym) {
  const prev = state.whaleSignals[sym];
  const baseScore = prev && Number.isFinite(prev.whaleScore) ? Math.round(prev.whaleScore * 0.55) : 0;
  const delta = Math.round((Math.random() - 0.48) * 44);
  const score = Math.max(-82, Math.min(82, baseScore + delta));
  const bidPct = Math.max(25, Math.min(75, 50 + Math.round(score * 0.25)));
  const activeWhale = Math.abs(score) >= 24;
  const whaleCount = activeWhale ? (Math.abs(score) >= 34 ? 3 : 2) : 0;
  const largestUsd = activeWhale ? (14000 + Math.abs(score) * 320) : 2800;

  return {
    symbol:sym,
    isDiscovered:discovered.has(sym),
    whaleScore:score,
    label:score>=24?"🐋 دخول حيتان شراء (محاكاة)":score<=-24?"🐋 تصريف حيتان بيع (محاكاة)":"سيولة متوازنة (محاكاة)",
    buyVolUsd:48000 + Math.max(0, score * 450),
    sellVolUsd:48000 + Math.max(0, -score * 450),
    whaleCount,
    largestUsd,
    bidPct,
    askPct:100 - bidPct,
    updatedAt:new Date().toISOString(),
    dataValid:true,
    simulated:true
  };
}

async function scanWhales(sym) {
  ensureSymbol(sym);

  try {
    const [trades,depth]=await Promise.all([
      fetchJson("/api/v3/trades?symbol="+encodeURIComponent(sym)+"&limit=100"),
      fetchJson("/api/v3/depth?symbol="+encodeURIComponent(sym)+"&limit=20")
    ]);

    if (!Array.isArray(trades)||!depth||!Array.isArray(depth.bids)||!Array.isArray(depth.asks)) {
      throw new Error("بيانات تدفق غير مكتملة");
    }

    let buy=0,sell=0;
    const values=[];

    for (const t of trades) {
      const usd=Number(t.price)*Number(t.qty);
      if (!Number.isFinite(usd)) continue;
      values.push({usd,maker:Boolean(t.isBuyerMaker)});
      if (t.isBuyerMaker) sell+=usd;
      else buy+=usd;
    }

    const sorted=values.map(x=>x.usd).sort((a,b)=>a-b);
    const median=sorted[Math.floor(sorted.length/2)]||100;
    const threshold=Math.max(median*5,discovered.has(sym)?2500:4500);

    let whaleBuy=0,whaleSell=0,count=0,largest=0;

    for (const v of values) {
      if (v.usd>=threshold) {
        count++;
        largest=Math.max(largest,v.usd);
        if(v.maker) whaleSell+=v.usd;
        else whaleBuy+=v.usd;
      }
    }

    let bids=0,asks=0;
    for(const [p,q] of depth.bids) bids+=Number(p)*Number(q);
    for(const [p,q] of depth.asks) asks+=Number(p)*Number(q);

    const total=buy+sell;
    const flow=total?(buy-sell)/total:0;
    const book=bids+asks;
    const imbalance=book?(bids-asks)/book:0;
    const wtotal=whaleBuy+whaleSell;
    const bias=wtotal?(whaleBuy-whaleSell)/wtotal:flow;
    const score=Math.max(-100,Math.min(100,Math.round(flow*45+bias*35+imbalance*20)));

    const sig={
      symbol:sym,
      isDiscovered:discovered.has(sym),
      whaleScore:score,
      label:score>=24?"🐋 دخول حيتان شراء":score<=-24?"🐋 تصريف حيتان بيع":"سيولة متوازنة",
      buyVolUsd:Math.round(buy),
      sellVolUsd:Math.round(sell),
      whaleCount:count,
      largestUsd:Math.round(largest),
      bidPct:Math.round(bids/Math.max(book,1)*100),
      askPct:Math.round(asks/Math.max(book,1)*100),
      updatedAt:new Date().toISOString(),
      dataValid:true,
      simulated:false
    };

    state.whaleSignals[sym]=sig;

    if(Math.abs(score)>=30&&count>=2) {
      const prev=state.whaleAlerts[0];
      if(!prev||prev.symbol!==sym||Date.now()-new Date(prev.time).getTime()>20000) {
        state.whaleAlerts.unshift({
          symbol:sym,
          isDiscovered:discovered.has(sym),
          side:score>0?"BUY":"SELL",
          score,
          largestUsd:sig.largestUsd,
          count,
          time:new Date().toISOString()
        });
        state.whaleAlerts=state.whaleAlerts.slice(0,30);
        log("WHALE",(score>0?"ضخ شراء ":"ضغط بيع ")+sym+" | القوة "+score);
      }
    }

    if(Math.abs(score)>=28&&count>=2) {
      setFocus(sym,score>0?"LONG":"SHORT",score,"تدفق حيتان مرصود فعلياً");
    }

    return sig;

  } catch(e) {
    const sig = buildFallbackWhaleSignal(sym);
    state.whaleSignals[sym] = sig;

    if(Math.abs(sig.whaleScore)>=30&&sig.whaleCount>=2) {
      const prev=state.whaleAlerts[0];
      if(!prev||prev.symbol!==sym||Date.now()-new Date(prev.time).getTime()>25000) {
        state.whaleAlerts.unshift({
          symbol:sym,
          isDiscovered:discovered.has(sym),
          side:sig.whaleScore>0?"BUY":"SELL",
          score:sig.whaleScore,
          largestUsd:sig.largestUsd,
          count:sig.whaleCount,
          time:new Date().toISOString()
        });
        state.whaleAlerts=state.whaleAlerts.slice(0,30);
        log("WHALE",(sig.whaleScore>0?"ضخ شراء ":"ضغط بيع ")+sym+" | القوة "+sig.whaleScore+" (وضع احتياطي)");
      }
    }

    if(Math.abs(sig.whaleScore)>=28&&sig.whaleCount>=2) {
      setFocus(sym,sig.whaleScore>0?"LONG":"SHORT",sig.whaleScore,"إشارة حيتان (وضع احتياطي)");
    }

    return sig;
  }
}

function validFocus() {
  const f=state.focusedWhale;
  if(!f) return null;

  if(Date.now()>f.expiresAt&&!state.positions.some(p=>p.symbol===f.symbol)) {
    state.focusedWhale=null;
    return null;
  }

  return f;
}

function setFocus(symbol,side,score,reason,manual=false) {
  const old=validFocus();

  if(!manual&&old&&old.manual&&old.symbol!==symbol&&Math.abs(score)<Math.abs(old.score)+20) return;
  if(!manual&&old&&!old.manual&&old.symbol!==symbol&&Math.abs(score)<=Math.abs(old.score)) return;

  state.focusedWhale={
    symbol,side,score,reason,manual,
    isDiscovered:discovered.has(symbol),
    setAt:new Date().toISOString(),
    expiresAt:Date.now()+FOCUS_TTL
  };

  state.activeSymbol=symbol;
  log("FOCUS","تركيز "+symbol+" "+side+" — "+reason);
}

function metrics(sym) {
  const a=state.ticks[sym]||[];
  const w=state.whaleSignals[sym];

  if(a.length<5||!w||!w.dataValid) {
    return {side:"HOLD",confidence:0,whale:w||null,momentum30s:0,skew:0};
  }

  const now=a[a.length-1].t;
  const cur=a[a.length-1].p;
  let past=a[0].p;

  for(let i=a.length-1;i>=0;i--) {
    if(now-a[i].t>=30000) {
      past=a[i].p;
      break;
    }
  }

  const mom=(cur-past)/Math.max(past,1e-9)*100;
  const recent=a.slice(-30);
  let up=0,dn=0;

  for(let i=1;i<recent.length;i++) {
    const r=(recent[i].p-recent[i-1].p)/Math.max(recent[i-1].p,1e-9)*100;
    if(r>0)up+=r*r;
    else dn+=r*r;
  }

  const skew=(up+dn)?(up-dn)/(up+dn):0;
  const f=validFocus();
  const focused=f&&f.symbol===sym;

  const side=
    mom>(focused?.008:.015)&&skew>(focused?.06:.11)&&w.whaleScore>=(focused?10:14)?"LONG":
    mom<-(focused?.008:.015)&&skew<-(focused?.06:.11)&&w.whaleScore<=-(focused?10:14)?"SHORT":
    "HOLD";

  const align=((mom>0&&skew>0&&w.whaleScore>0)||(mom<0&&skew<0&&w.whaleScore<0))?16:0;

  const confidence=Math.min(
    98,
    Math.round(
      48+align+
      Math.min(18,Math.abs(w.whaleScore)*.25)+
      (focused?8:0)+
      Math.min(14,Math.abs(skew)*18)+
      Math.min(10,Math.abs(mom)*80)
    )
  );

  return {side,confidence,whale:w,momentum30s:mom,skew};
}

function openPaper(sym,side,origin) {
  if(!state.botRunning||state.positions.length>=(state.mode==="focus"?1:3)||state.positions.some(p=>p.symbol===sym)) return false;
  if(Date.now()-(state.priceTimes[sym]||0)>PRICE_STALE_MS) return false;

  const m=+(state.balance*state.params.sizePct/100).toFixed(2);
  const entry=state.prices[sym];

  if(m<1||!entry) return false;

  const sl=side==="LONG"?entry*(1-state.params.sl/100):entry*(1+state.params.sl/100);
  const tp=side==="LONG"?entry*(1+state.params.tp/100):entry*(1-state.params.tp/100);

  state.positions.push({
    id:Date.now()+"-"+Math.random().toString(36).slice(2,7),
    symbol:sym,side,origin,
    isDiscovered:discovered.has(sym),
    entry,margin:m,sl,tp,
    openedAt:new Date().toISOString()
  });

  state.lastTradeAt=Date.now();
  log("PAPER","فتح صفقة افتراضية "+side+" على "+sym);
  saveState();
  return true;
}

function closePaper(id,reason) {
  const i=state.positions.findIndex(p=>p.id===id);
  if(i<0)return;

  const p=state.positions[i];
  const cur=state.prices[p.symbol];

  if(!cur||Date.now()-(state.priceTimes[p.symbol]||0)>PRICE_STALE_MS)return;

  const pct=p.side==="LONG"?(cur-p.entry)/p.entry:(p.entry-cur)/p.entry;
  const pnl=+(p.margin*pct).toFixed(2);

  state.balance=Math.max(0,+(state.balance+pnl).toFixed(2));
  state.totalClosed++;
  if(pnl>0)state.wins++;

  state.positions.splice(i,1);

  state.tradeHistory.unshift({
    ...p,exit:cur,pnl,
    pct:+(pct*100).toFixed(2),
    reason,
    balanceAfter:state.balance,
    closedAt:new Date().toISOString()
  });

  state.tradeHistory=state.tradeHistory.slice(0,300);
  log("CLOSER","إغلاق "+p.symbol+" "+reason+" | "+pnl+"$");
  saveState();
}

function checkPositions() {
  for(const p of [...state.positions]) {
    if(Date.now()-(state.priceTimes[p.symbol]||0)>PRICE_STALE_MS)continue;

    const c=state.prices[p.symbol];

    if(p.side==="LONG") {
      if(c>=p.tp)closePaper(p.id,"هدف TP");
      else if(c<=p.sl)closePaper(p.id,"وقف SL");
    } else {
      if(c<=p.tp)closePaper(p.id,"هدف TP");
      else if(c>=p.sl)closePaper(p.id,"وقف SL");
    }
  }
}

async function tradeCycle() {
  const syms=activeSymbols();

  if(state.botRunning&&Date.now()-state.lastTradeAt>4500) {
    const f=validFocus();
    let pool=f?[f.symbol,...syms.filter(s=>s!==f.symbol)]:syms;

    if(state.mode==="focus"&&f)pool=[f.symbol];

    for(const s of pool) {
      const q=metrics(s);
      if((q.side==="LONG"||q.side==="SHORT")&&q.confidence>=state.params.conf&&openPaper(s,q.side,f&&f.symbol===s?"WHALE-FOCUS":"WHALE+QUANT"))break;
    }
  }
}

function summary() {
  const h=state.tradeHistory;
  const wins=h.filter(x=>Number(x.pnl)>0);
  const loss=h.filter(x=>Number(x.pnl)<0);
  const net=+(h.reduce((a,x)=>a+Number(x.pnl||0),0)).toFixed(2);

  const by={};
  for(const t of h)by[t.symbol]=(by[t.symbol]||0)+Number(t.pnl||0);

  const best=Object.keys(by).sort((a,b)=>by[b]-by[a])[0];

  return {
    totalClosed:state.totalClosed,
    wins:state.wins,
    winRate:state.totalClosed?Math.round(state.wins/state.totalClosed*100):0,
    netPnl:net,
    avgWin:wins.length?+(wins.reduce((a,x)=>a+x.pnl,0)/wins.length).toFixed(2):0,
    avgLoss:loss.length?+(loss.reduce((a,x)=>a+x.pnl,0)/loss.length).toFixed(2):0,
    bestSymbol:best?{symbol:best,pnl:+by[best].toFixed(2)}:null,
    discoveredCount:discovered.size,
    totalTradesLogged:h.length
  };
}

function json(res,obj,status=200) {
  res.writeHead(status,{
    "Content-Type":"application/json; charset=utf-8",
    "Cache-Control":"no-store"
  });
  res.end(JSON.stringify(obj));
}

function readBody(req) {
  return new Promise(resolve=>{
    let s="";
    req.on("data",c=>{
      s+=c;
      if(s.length>100000)req.destroy();
    });
    req.on("end",()=>{
      try {resolve(JSON.parse(s||"{}"));}
      catch(_) {resolve({});}
    });
  });
}

const HTML = String.raw`<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#050811">
<title>GROK WHALE RADAR 24/7</title>
<style>
:root{--bg:#050811;--panel:rgba(13,20,38,.94);--panel2:rgba(19,29,54,.96);--border:rgba(56,189,248,.25);--text:#f8fafc;--muted:#94a3b8;--cyan:#22d3ee;--buy:#10b981;--sell:#fb7185;--amber:#fbbf24}
*{box-sizing:border-box}
body{margin:0;padding:14px;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Tahoma,sans-serif;background:radial-gradient(circle at 15% 8%,rgba(34,211,238,.14),transparent 36%),radial-gradient(circle at 85% 12%,rgba(167,139,250,.14),transparent 38%),var(--bg);color:var(--text)}
.wrap{max-width:1020px;margin:auto}
.hero,.card,.stat{background:var(--panel);border:1px solid var(--border);border-radius:18px;padding:15px;margin-bottom:12px}
.hero{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}
.brand{display:flex;align-items:center;gap:12px}
.logo{width:48px;height:48px;border-radius:14px;display:grid;place-items:center;font-size:25px;background:#123047;border:1px solid var(--cyan)}
.title{font-size:18px;font-weight:900}
.sub{font-size:12px;color:var(--muted);margin-top:5px}
.actions{display:flex;gap:8px;flex-wrap:wrap}
.btn,.btn-sm{border:1px solid rgba(34,211,238,.35);border-radius:10px;padding:9px 13px;font-weight:800;cursor:pointer;background:rgba(34,211,238,.13);color:var(--cyan);text-decoration:none}
.green{background:var(--buy);color:#03150e;border:0}
.red{background:var(--sell);color:white;border:0}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:10px;margin-bottom:12px}
.stat{margin:0}
.label{font-size:12px;color:var(--muted)}
.value{font-size:23px;font-weight:900;margin-top:6px}
.hint{font-size:12px;color:var(--cyan);margin-top:4px}
.two{display:grid;grid-template-columns:repeat(auto-fit,minmax(290px,1fr));gap:12px}
.cardhead{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:12px;font-weight:900}
.focus{padding:13px;border:1px solid var(--border);border-radius:14px;background:var(--panel2)}
.item,.trade{padding:11px;margin:8px 0;background:var(--panel2);border:1px solid rgba(148,163,184,.16);border-radius:12px;display:flex;justify-content:space-between;align-items:center;gap:10px}
.buy{color:var(--buy)}
.sell{color:var(--sell)}
.amber{color:var(--amber)}
.log{padding:8px 0;border-bottom:1px solid rgba(148,163,184,.12);font-size:12px}
.small{font-size:11px;color:var(--muted)}
.status{font-weight:800;color:var(--amber)}
.status.ok{color:var(--buy)}
.status.bad{color:var(--sell)}
</style>
</head>
<body>
<div class="wrap">
<div class="hero">
  <div class="brand">
    <div class="logo">🐋</div>
    <div>
      <div class="title">GROK WHALE RADAR 24/7</div>
      <div id="status" class="sub status">جارٍ فحص اتصال الخادم...</div>
      <div id="feed" class="sub">جارٍ فحص مصدر الأسعار...</div>
    </div>
  </div>
  <div class="actions">
    <button id="mode" class="btn" onclick="post('/api/mode')">وضع التركيز</button>
    <a class="btn" href="/api/trades.csv">CSV</a>
    <button class="btn green" onclick="post('/api/toggle')">تشغيل/إيقاف</button>
    <button class="btn red" onclick="post('/api/kill')">طوارئ</button>
  </div>
</div>

<div class="grid">
  <div class="stat">
    <div class="label">الرصيد الافتراضي</div>
    <div id="bal" class="value">$100.00</div>
    <div id="pnl" class="hint">صافي الأداء: $0.00</div>
  </div>
  <div class="stat">
    <div class="label">العملة المركّز عليها</div>
    <div id="focusCoin" class="value" style="color:var(--cyan)">تلقائي</div>
    <div id="focusReason" class="hint">بانتظار إشارة حيتان مؤكدة</div>
  </div>
  <div class="stat">
    <div class="label">العملات المكتشفة</div>
    <div id="discovered" class="value amber">0</div>
    <div class="hint">خارج القائمة الأساسية</div>
  </div>
  <div class="stat">
    <div class="label">الصفقات / نسبة الفوز</div>
    <div id="stats" class="value">0 | 0%</div>
    <div id="best" class="hint">أفضل عملة: —</div>
  </div>
</div>

<div class="two">
  <section class="card">
    <div class="cardhead">
      🎯 التركيز والعملات المكتشفة
      <button class="btn-sm" onclick="clearFocus()">مسح التركيز</button>
    </div>
    <div id="focusBox" class="focus">رادار الحيتان في وضع المسح النشط</div>
    <div id="discoveredBox" class="sub">بانتظار بيانات المسح...</div>
  </section>

  <section class="card">
    <div class="cardhead">📊 الصفقات الافتراضية النشطة والمغلقة</div>
    <div id="trades" class="sub">لا توجد صفقات مسجلة بعد</div>
  </section>
</div>

<section class="card">
  <div class="cardhead">🐋 رادار تدفق السيولة والحيتان</div>
  <div id="whales" class="sub">بانتظار بيانات السيولة...</div>
</section>

<section class="card">
  <div class="cardhead">سجل العمليات الفوري</div>
  <div id="logs"></div>
</section>

<div class="small">تنبيه: هذه لوحة محاكاة فقط. لا ترسل أوامر شراء أو بيع إلى Binance.</div>
</div>

<script>
async function api(url,body) {
  const r=await fetch(url,{
    method:body===undefined?"GET":"POST",
    headers:{"Content-Type":"application/json"},
    body:body===undefined?undefined:JSON.stringify(body),
    cache:"no-store"
  });
  if(!r.ok)throw new Error("HTTP "+r.status);
  return r.json();
}

async function post(url) {
  try {
    await api(url,{});
    await refresh();
  } catch(e) {
    document.getElementById("status").textContent="تعذر تنفيذ الأمر: "+e.message;
  }
}

async function clearFocus() {
  try {
    await api("/api/focus",{clear:true});
    await refresh();
  } catch(e) {}
}

async function focusCoin(symbol,side) {
  try {
    await api("/api/focus",{symbol,side});
    await refresh();
  } catch(e) {}
}

function money(n) {
  return "$"+Number(n||0).toFixed(2);
}

function price(n) {
  n=Number(n||0);
  return n>=1000?"$"+n.toFixed(2):n>=1?"$"+n.toFixed(3):"$"+n.toFixed(5);
}

async function refresh() {
  const status=document.getElementById("status");

  try {
    const d=await api("/api/state");

    status.textContent="الخادم متصل"+(d.botRunning?" • المحرك يعمل":" • المحرك متوقف");
    status.className="sub status ok";

    document.getElementById("feed").textContent=
      "المصدر: "+(d.feed.priceSource || "محاكاة آمنة")+
      " • "+d.feed.message;

    document.getElementById("bal").textContent=money(d.balance);
    document.getElementById("pnl").textContent="صافي الأداء: "+(d.summaryStats.netPnl>=0?"+":"")+money(d.summaryStats.netPnl);
    document.getElementById("focusCoin").textContent=d.focusedWhale?d.focusedWhale.symbol:"تلقائي";
    document.getElementById("focusReason").textContent=d.focusedWhale?d.focusedWhale.reason:"بانتظار إشارة حيتان مؤكدة";
    document.getElementById("discovered").textContent=d.discoveredSymbols.length+" عملة";
    document.getElementById("stats").textContent=d.totalClosed+" | "+d.summaryStats.winRate+"%";
    document.getElementById("best").textContent=d.summaryStats.bestSymbol?"أفضل عملة: "+d.summaryStats.bestSymbol.symbol+" ("+money(d.summaryStats.bestSymbol.pnl)+")":"أفضل عملة: —";
    document.getElementById("mode").textContent=d.mode==="focus"?"الوضع: تركيز حصري 🎯":"الوضع: أولوية الحوت 🌐";

    const f=d.focusedWhale;

    document.getElementById("focusBox").innerHTML=f?
      "<b>"+f.symbol+"</b> — "+(f.side==="LONG"?"شراء LONG":"بيع SHORT")+
      "<div class='sub'>"+f.reason+"</div>":
      "رادار الحيتان في وضع المسح النشط";

    document.getElementById("discoveredBox").innerHTML=d.discoveredSymbols.length?
      d.discoveredSymbols.map(x=>
        "<div class='item'><div><b>"+x.symbol+"</b><div class='small'>"+x.reason+
        "</div></div><button class='btn-sm' onclick=\"focusCoin('"+x.symbol+"','"+(x.priceChangePct24h>=0?"LONG":"SHORT")+"')\">تركيز هنا</button></div>"
      ).join(""):
      "<div class='sub'>لم يتم رصد عملات جديدة مستوفية للشروط بعد.</div>";

    document.getElementById("whales").innerHTML=
      d.whaleSignals.filter(Boolean).map(w=>
        "<div class='item'><div><b>"+w.symbol+"</b><div class='small'>"+
        (w.dataValid?w.label+" • القوة "+w.whaleScore+" • شراء "+w.bidPct+"%":"بيانات غير متاحة: "+(w.error||""))+
        "</div><div class='small'>السعر: "+price(d.prices[w.symbol])+"</div></div>"+
        "<button class='btn-sm' onclick=\"focusCoin('"+w.symbol+"','"+(w.whaleScore<0?"SHORT":"LONG")+"')\">تركيز هنا</button></div>"
      ).join("")||"لا توجد بيانات حيتان حتى الآن";

    const opens=d.positions.map(p=>
      "<div class='trade'><div><b>"+p.symbol+"</b> "+p.side+
      "<div class='small'>دخول "+price(p.entry)+" • الحالي "+price(p.currentPrice)+" • هدف "+price(p.tp)+
      "</div></div><b class='"+(p.unrealizedPnl>=0?"buy":"sell")+"'>"+money(p.unrealizedPnl)+"</b></div>"
    ).join("");

    const closed=d.tradeHistory.slice(0,6).map(p=>
      "<div class='trade'><div><b>"+p.symbol+"</b> "+p.side+
      "<div class='small'>"+(p.reason||"إغلاق")+" • هامش "+money(p.margin)+
      "</div></div><b class='"+(p.pnl>=0?"buy":"sell")+"'>"+money(p.pnl)+"</b></div>"
    ).join("");

    document.getElementById("trades").innerHTML=opens+closed||"لا توجد صفقات مسجلة بعد";

    document.getElementById("logs").innerHTML=d.logs.slice(0,15).map(x=>
      "<div class='log'><b>"+x.agent+"</b> — "+x.msg+"</div>"
    ).join("");

  } catch(e) {
    status.textContent="تعذر جلب بيانات الخادم: "+e.message+" • إعادة المحاولة تلقائياً";
    status.className="sub status bad";
    document.getElementById("feed").textContent="تعذر قراءة بيانات المحرك";
  }
}

refresh();
setInterval(refresh,5000);
</script>
</body>
</html>`;

const server=http.createServer(async(req,res)=>{
  res.setHeader("Access-Control-Allow-Origin","*");
  res.setHeader("Access-Control-Allow-Methods","GET,POST,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers","Content-Type");

  if(req.method==="OPTIONS") {
    res.writeHead(204);
    return res.end();
  }

  const p=(req.url||"/").split("?")[0];

  if(p==="/health") {
    return json(res,{
      ok:true,
      service:"GROK WHALE RADAR",
      version:"4.4",
      uptimeSec:Math.round(process.uptime()),
      botRunning:state.botRunning,
      websocket:wsConnected,
      fallbackMode:fallbackModeActive,
      priceSource:priceSourceLabel
    });
  }

  if(p==="/api/state"&&req.method==="GET") {
    const syms=activeSymbols();
    const now=Date.now();

    const positions=state.positions.map(x=>{
      const cur=state.prices[x.symbol]||x.entry;
      const pct=x.side==="LONG"?(cur-x.entry)/x.entry:(x.entry-cur)/x.entry;
      return {
        ...x,
        currentPrice:cur,
        unrealizedPnl:+(x.margin*pct).toFixed(2),
        unrealizedPct:+(pct*100).toFixed(2)
      };
    });

    const discoveredList=[...discovered.entries()].map(([symbol,v])=>({symbol,...v}));
    const fresh=syms.filter(s=>now-(state.priceTimes[s]||0)<=PRICE_STALE_MS).length;
    const restFresh=now-lastRestOkAt<60000;
    const externalFresh=now-lastExternalPriceOkAt<120000;
    const message=wsConnected?"تدفق WebSocket مباشر":restFresh?"بيانات REST متاحة":externalFresh?"أسعار حقيقية عبر CoinGecko":"وضع احتياطي آمن (محاكاة مضبوطة)";

    return json(res,{
      balance:state.balance,
      initialBalance:state.initialBalance,
      botRunning:state.botRunning,
      mode:state.mode,
      focusedWhale:validFocus(),
      feed:{
        connected:wsConnected&&now-wsLastMessageAt<30000,
        restFresh,
        externalFresh,
        priceSource:priceSourceLabel,
        fallbackActive:fallbackModeActive,
        freshSymbols:fresh,
        totalSymbols:syms.length,
        message,
        lastRestError,
        lastScanError
      },
      lastMarketScanAt:state.lastMarketScanAt,
      activeSymbols:syms,
      discoveredSymbols:discoveredList,
      summaryStats:summary(),
      prices:state.prices,
      whaleSignals:Object.values(state.whaleSignals).filter(Boolean),
      positions,
      wins:state.wins,
      totalClosed:state.totalClosed,
      params:state.params,
      logs:state.logs.slice(0,35),
      tradeHistory:state.tradeHistory.slice(0,120)
    });
  }

  if(p==="/api/trades.csv") {
    const head="id,symbol,side,origin,entry,exit,margin,pnl,pct,reason,openedAt,closedAt";

    const rows=state.tradeHistory.map(t=>[
      t.id,t.symbol,t.side,t.origin,t.entry,t.exit,t.margin,t.pnl,t.pct,
      '"'+String(t.reason||"").replace(/"/g,'""')+'"',
      '"'+(t.openedAt||"")+'"',
      '"'+(t.closedAt||"")+'"'
    ].join(","));

    res.writeHead(200,{
      "Content-Type":"text/csv; charset=utf-8",
      "Content-Disposition":"attachment; filename=whale-trades-log.csv"
    });

    return res.end("\uFEFF"+[head,...rows].join("\n"));
  }

  if(p==="/api/focus"&&req.method==="POST") {
    const b=await readBody(req);

    if(b.clear) {
      state.focusedWhale=null;
      log("FOCUS","تم إلغاء التركيز اليدوي");
      saveState();
      return json(res,{ok:true});
    }

    const s=String(b.symbol||"").toUpperCase().trim();

    if(!/^[A-Z0-9]{3,20}USDT$/.test(s)) {
      return json(res,{ok:false,error:"رمز غير صالح"},400);
    }

    const sig=state.whaleSignals[s];
    const side=b.side==="SHORT"?"SHORT":"LONG";

    setFocus(
      s,
      side,
      sig&&sig.dataValid?sig.whaleScore:(side==="LONG"?40:-40),
      "تركيز يدوي من لوحة التحكم",
      true
    );

    saveState();
    connectWebSocket();

    return json(res,{ok:true,focusedWhale:state.focusedWhale});
  }

  if(p==="/api/mode"&&req.method==="POST") {
    state.mode=state.mode==="focus"?"multi":"focus";
    log("SYSTEM","تغيير الوضع إلى "+state.mode);
    saveState();
    return json(res,{ok:true,mode:state.mode});
  }

  if(p==="/api/toggle"&&req.method==="POST") {
    state.botRunning=!state.botRunning;
    log("SYSTEM",state.botRunning?"تم تشغيل المحرك الافتراضي":"تم إيقاف المحرك");
    saveState();
    return json(res,{ok:true,botRunning:state.botRunning});
  }

  if(p==="/api/kill"&&req.method==="POST") {
    state.botRunning=false;
    for(const x of [...state.positions])closePaper(x.id,"إيقاف طارئ");
    log("SYSTEM","تم تفعيل الإيقاف الطارئ");
    saveState();
    return json(res,{ok:true});
  }

  if(p==="/"||p==="/index.html") {
    res.writeHead(200,{
      "Content-Type":"text/html; charset=utf-8",
      "Cache-Control":"no-store"
    });
    return res.end(HTML);
  }

  return json(res,{ok:false,error:"Not found"},404);
});

loadState();

for(const s of CORE)ensureSymbol(s);

server.listen(PORT,"0.0.0.0",()=>{
  log("SYSTEM","GROK WHALE RADAR V4.4 FIXED يعمل على المنفذ "+PORT);

  connectWebSocket();
  scanMarket();
  pollRestPrices();

  setInterval(()=>{
    pollRestPrices();
    tradeCycle();
  },4000);

  setInterval(scanMarket,35000);

  setInterval(()=>{
    const syms=activeSymbols();
    if(!syms.length)return;

    const f=validFocus();
    const s=f&&whaleCursor%2===0?f.symbol:syms[whaleCursor%syms.length];
    whaleCursor++;

    scanWhales(s);
  },3500);

  setInterval(()=>{
    if(!fallbackModeActive) connectWebSocket();
    saveState();
  },30000);
});

process.on("uncaughtException",e=>console.error("Uncaught exception:",e));
process.on("unhandledRejection",e=>console.error("Unhandled rejection:",e));

process.on("SIGTERM",()=>{
  try {
    if(ws)ws.close();
    saveState();
  } finally {
    server.close(()=>process.exit(0));
  }
});
