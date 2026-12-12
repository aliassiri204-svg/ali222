<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>معاينة تصميم رادار الحيتان - GROK WHALE DESK</title>
  <style>
    :root {
      --bg: #050811;
      --panel: rgba(13, 20, 38, 0.88);
      --panel-2: rgba(19, 29, 54, 0.92);
      --border: rgba(56, 189, 248, 0.2);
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
        radial-gradient(circle at 15% 10%, rgba(34, 211, 238, 0.14), transparent 35%),
        radial-gradient(circle at 85% 15%, rgba(167, 139, 250, 0.14), transparent 38%),
        var(--bg);
      color: var(--text);
      padding: 16px;
    }
    .wrap { max-width: 980px; margin: 0 auto; }
    .hero {
      background: linear-gradient(135deg, rgba(15, 23, 42, 0.95), rgba(11, 27, 46, 0.92));
      border: 1px solid var(--border);
      border-radius: 20px;
      padding: 18px;
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 14px;
      box-shadow: 0 20px 50px rgba(0, 0, 0, 0.45);
      margin-bottom: 14px;
    }
    .brand { display: flex; align-items: center; gap: 12px; }
    .logo {
      width: 46px; height: 46px; border-radius: 14px;
      display: grid; place-items: center; font-size: 22px;
      background: linear-gradient(135deg, rgba(34,211,238,0.22), rgba(167,139,250,0.22));
      border: 1px solid rgba(34,211,238,0.35);
    }
    .title { font-size: 18px; font-weight: 800; letter-spacing: -0.2px; }
    .sub { font-size: 12px; color: var(--muted); margin-top: 3px; }
    .pill {
      display: inline-flex; align-items: center; gap: 6px;
      padding: 6px 12px; border-radius: 999px; font-size: 12px; font-weight: 700;
      background: rgba(16, 185, 129, 0.14); color: var(--buy);
      border: 1px solid rgba(16, 185, 129, 0.3);
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--buy); box-shadow: 0 0 10px var(--buy); }

    .grid-3 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
      gap: 12px;
      margin-bottom: 14px;
    }
    .stat {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 16px;
      padding: 14px;
    }
    .stat-label { font-size: 12px; color: var(--muted); }
    .stat-val { font-size: 22px; font-weight: 800; margin-top: 6px; }
    .stat-hint { font-size: 11px; color: var(--cyan); margin-top: 4px; }

    .grid-2 {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(310px, 1fr));
      gap: 14px;
      margin-bottom: 14px;
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 18px;
      padding: 16px;
    }
    .card-head {
      display: flex; justify-content: space-between; align-items: center; gap: 8px;
      margin-bottom: 12px;
    }
    .card-title { font-size: 15px; font-weight: 800; }

    .focus-box {
      background: linear-gradient(135deg, rgba(34,211,238,0.12), rgba(167,139,250,0.10));
      border: 1px solid rgba(34,211,238,0.35);
      border-radius: 15px;
      padding: 14px;
      margin-bottom: 12px;
    }
    .focus-top { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
    .coin-badge { font-size: 16px; font-weight: 900; color: var(--cyan); }
    .tag-new {
      font-size: 11px; font-weight: 800; padding: 3px 8px; border-radius: 8px;
      background: rgba(251, 191, 36, 0.16); color: var(--amber);
      border: 1px solid rgba(251, 191, 36, 0.35);
    }

    .whale-item {
      background: var(--panel-2);
      border: 1px solid rgba(148, 163, 184, 0.14);
      border-radius: 14px;
      padding: 12px;
      margin-bottom: 10px;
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
      border-radius: 10px;
      font-size: 11px;
      font-weight: 700;
      cursor: pointer;
      white-space: nowrap;
    }
    .btn-sm.active {
      background: var(--cyan);
      color: #041018;
    }

    .trade-card {
      background: var(--panel-2);
      border: 1px solid rgba(148, 163, 184, 0.14);
      border-radius: 15px;
      padding: 12px 14px;
      margin-bottom: 10px;
      display: grid;
      grid-template-columns: 1fr auto;
      gap: 10px;
      align-items: center;
    }
    .trade-card:last-child { margin-bottom: 0; }
    .side-pill {
      display: inline-block; padding: 3px 9px; border-radius: 8px;
      font-size: 11px; font-weight: 800; margin-right: 6px;
    }
    .side-buy { background: rgba(16, 185, 129, 0.16); color: var(--buy); border: 1px solid rgba(16,185,129,0.35); }
    .side-sell { background: rgba(251, 113, 133, 0.16); color: var(--sell); border: 1px solid rgba(251,113,133,0.35); }
    .prices-row { font-size: 12px; color: var(--muted); margin-top: 6px; }
    .prices-row b { color: var(--text); }
    .pnl-box { text-align: left; }
    .pnl-val { font-size: 15px; font-weight: 800; }
    .pos { color: var(--buy); }
    .neg { color: var(--sell); }
    .preview-note {
      font-size: 12px;
      color: var(--muted);
      text-align: center;
      margin-top: 8px;
    }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="hero">
      <div class="brand">
        <div class="logo">🐋</div>
        <div>
          <div class="title">GROK WHALE RADAR — معاينة الواجهة العصرية</div>
          <div class="sub">مسح تلقائي للعملات الجديدة + تركيز فوري على حركة الحوت + عرض مرتب للصفقات</div>
        </div>
      </div>
      <div class="pill"><span class="dot"></span> تركيز نشط على عملة الحوت</div>
    </div>

    <div class="grid-3">
      <div class="stat">
        <div class="stat-label">الرصيد الحالي</div>
        <div class="stat-val">$104.80</div>
        <div class="stat-hint">صافي أداء +4.80$</div>
      </div>
      <div class="stat">
        <div class="stat-label">العملة المركّز عليها الآن</div>
        <div class="stat-val" id="focusedCoin" style="color:var(--cyan);">PEPEUSDT</div>
        <div class="stat-hint" id="focusedReason">دخول حوت شراء • قوة +68</div>
      </div>
      <div class="stat">
        <div class="stat-label">العملات المكتشفة حديثاً</div>
        <div class="stat-val" style="color:var(--amber);">3 عملات</div>
        <div class="stat-hint">خارج القائمة الثابتة تلقائياً</div>
      </div>
    </div>

    <div class="grid-2">
      <div class="card">
        <div class="card-head">
          <div class="card-title">🔎 رادار العملات المكتشفة والتركيز</div>
          <span class="tag-new">مسح السوق حي</span>
        </div>

        <div class="focus-box">
          <div class="focus-top">
            <div>
              <span class="coin-badge" id="boxCoin">PEPEUSDT</span>
              <span class="tag-new">مكتشفة حديثاً</span>
            </div>
            <span class="side-pill side-buy" id="boxSide">تركيز شراء LONG</span>
          </div>
          <div class="sub" id="boxDetail" style="margin-top:8px;">
            رُصد ضخ شراء حيتان بقوة +68 مع ارتفاع حجم التداول — البوت يركّز على هذه العملة الآن لمتابعة فرص الدخول.
          </div>
        </div>

        <div class="whale-item">
          <div>
            <div><b>WIFUSDT</b> <span class="tag-new">مكتشفة</span></div>
            <div class="sub">🐋 تصريف حيتان بيع • قوة -61 • BID 34%</div>
          </div>
          <button class="btn-sm" onclick="setFocus('WIFUSDT', 'تصريف حيتان بيع • قوة -61', 'تركيز بيع SHORT', 'side-sell', 'رُصد ضغط بيع حيتان قوي — البوت يركّز على فرص البيع SHORT على WIFUSDT.')">تركيز هنا</button>
        </div>

        <div class="whale-item">
          <div>
            <div><b>PEPEUSDT</b> <span class="tag-new">مكتشفة</span></div>
            <div class="sub">🐋 دخول حيتان شراء • قوة +68 • BID 64%</div>
          </div>
          <button class="btn-sm active" onclick="setFocus('PEPEUSDT', 'دخول حيتان شراء • قوة +68', 'تركيز شراء LONG', 'side-buy', 'رُصد ضخ شراء حيتان بقوة +68 مع ارتفاع حجم التداول — البوت يركّز على هذه العملة الآن.')">مُركّز عليها</button>
        </div>
      </div>

      <div class="card">
        <div class="card-head">
          <div class="card-title">📊 الصفقات المرتبة (دخول شراء / بيع)</div>
          <span class="sub">عرض واضح للاتجاه والنتيجة</span>
        </div>

        <div class="trade-card">
          <div>
            <div>
              <b>PEPEUSDT</b>
              <span class="side-pill side-buy">شراء LONG</span>
              <span class="tag-new">عملة حوت</span>
            </div>
            <div class="prices-row">دخول: <b>$0.01842</b> • هدف TP: <b>$0.01871</b> • وقف SL: <b>$0.01827</b></div>
          </div>
          <div class="pnl-box">
            <div class="pnl-val pos">+$1.45</div>
            <div class="sub">+7.2% • نشطة</div>
          </div>
        </div>

        <div class="trade-card">
          <div>
            <div>
              <b>WIFUSDT</b>
              <span class="side-pill side-sell">بيع SHORT</span>
              <span class="tag-new">عملة حوت</span>
            </div>
            <div class="prices-row">دخول: <b>$2.410</b> • خروج: <b>$2.376</b> • هامش: <b>$20.00</b></div>
          </div>
          <div class="pnl-box">
            <div class="pnl-val pos">+$0.28</div>
            <div class="sub">+1.41% • هدف TP</div>
          </div>
        </div>

        <div class="trade-card">
          <div>
            <div>
              <b>SOLUSDT</b>
              <span class="side-pill side-buy">شراء LONG</span>
            </div>
            <div class="prices-row">دخول: <b>$215.57</b> • خروج: <b>$213.74</b> • هامش: <b>$20.00</b></div>
          </div>
          <div class="pnl-box">
            <div class="pnl-val neg">-$0.17</div>
            <div class="sub">-0.85% • وقف SL</div>
          </div>
        </div>
      </div>
    </div>

    <div class="preview-note">نموذج معاينة توضيحي قبل تطبيق التعديلات الفعلية على الكود والواجهة.</div>
  </div>

  <script>
    function setFocus(coin, reason, sideText, sideClass, detail) {
      document.getElementById('focusedCoin').textContent = coin;
      document.getElementById('focusedReason').textContent = reason;
      document.getElementById('boxCoin').textContent = coin;
      document.getElementById('boxDetail').textContent = detail;
      const sideEl = document.getElementById('boxSide');
      sideEl.textContent = sideText;
      sideEl.className = 'side-pill ' + sideClass;
      document.querySelectorAll('.btn-sm').forEach(b => {
        b.classList.remove('active');
        b.textContent = 'تركيز هنا';
      });
    }
  </script>
</body>
</html>
