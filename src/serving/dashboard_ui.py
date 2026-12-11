"""Self-contained 3-tab interactive Quant, MLOps & Odysseus Analytics Platform UI."""

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Finnhub Quant & MLOps Platform</title>
  <style>
    :root {
      --bg: #0a0e17;
      --panel: #111827;
      --panel-alt: #161f31;
      --border: #1f2937;
      --text: #e5e7eb;
      --muted: #9ca3af;
      --accent: #38bdf8;
      --bull: #22c55e;
      --bear: #ef4444;
      --vwap: #f59e0b;
      --warn: #f97316;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      font-size: 13px;
    }
    header {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 12px 20px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 10px;
      font-weight: 700;
      font-size: 15px;
    }
    .badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 3px 10px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 600;
      background: rgba(34, 197, 94, 0.14);
      color: var(--bull);
      border: 1px solid rgba(34, 197, 94, 0.35);
    }
    .badge.degraded {
      background: rgba(239, 68, 68, 0.15);
      color: var(--bear);
      border-color: rgba(239, 68, 68, 0.4);
    }
    .nav-tabs {
      display: flex;
      gap: 6px;
      padding: 10px 20px 0;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
    }
    .tab-btn {
      background: transparent;
      color: var(--muted);
      border: 1px solid transparent;
      border-bottom: none;
      border-radius: 8px 8px 0 0;
      padding: 8px 14px;
      font-size: 12px;
      font-weight: 600;
      cursor: pointer;
    }
    .tab-btn.active {
      background: var(--bg);
      color: var(--accent);
      border-color: var(--border);
    }
    .tab-view { display: none; flex-direction: column; gap: 14px; }
    .tab-view.active { display: flex; }
    .controls { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
    select, button, a.btn-link {
      background: var(--panel-alt);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 10px;
      font-size: 12px;
      cursor: pointer;
      text-decoration: none;
    }
    button:hover, select:hover, a.btn-link:hover { border-color: var(--accent); }
    main {
      padding: 16px 20px;
      max-width: 1600px;
      margin: 0 auto;
    }
    .ticker-strip, .ml-strip {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 10px;
    }
    .ticker-card, .ml-card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px 12px;
    }
    .ticker-card { cursor: pointer; transition: border-color 0.15s ease; }
    .ticker-card:hover { border-color: var(--accent); }
    .ticker-card.active {
      border-color: var(--accent);
      background: linear-gradient(180deg, rgba(56, 189, 248, 0.12), var(--panel));
    }
    .ml-card { background: var(--panel-alt); }
    .ml-label { font-size: 11px; color: var(--muted); text-transform: uppercase; }
    .ml-value { font-size: 16px; font-weight: 700; margin-top: 4px; }
    .ml-sub { font-size: 11px; color: var(--muted); margin-top: 3px; }
    .ticker-top {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 4px;
    }
    .sym { font-weight: 700; font-size: 13px; color: #f9fafb; }
    .anom-pill {
      font-size: 10px;
      font-weight: 700;
      padding: 2px 6px;
      border-radius: 999px;
      background: rgba(34, 197, 94, 0.15);
      color: var(--bull);
    }
    .anom-pill.warn { background: rgba(249, 115, 22, 0.2); color: var(--warn); }
    .anom-pill.high { background: rgba(239, 68, 68, 0.2); color: var(--bear); }
    .price-big { font-size: 18px; font-weight: 700; font-variant-numeric: tabular-nums; }
    .ticker-meta {
      display: flex;
      justify-content: space-between;
      color: var(--muted);
      font-size: 11px;
      margin-top: 4px;
    }
    .chart-panel, .table-box {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px 14px;
      overflow-x: auto;
    }
    .panel-head {
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      margin-bottom: 10px;
    }
    .panel-title { font-weight: 600; font-size: 14px; }
    .legend { display: flex; gap: 14px; font-size: 11px; color: var(--muted); }
    .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 4px; }
    .canvas-wrap { position: relative; width: 100%; height: 320px; }
    .canvas-sm { position: relative; width: 100%; height: 240px; }
    canvas { width: 100%; height: 100%; display: block; }
    .tooltip {
      position: absolute;
      pointer-events: none;
      background: rgba(10, 14, 23, 0.94);
      border: 1px solid var(--accent);
      border-radius: 6px;
      padding: 8px 10px;
      font-size: 11px;
      font-variant-numeric: tabular-nums;
      display: none;
      z-index: 10;
      min-width: 170px;
    }
    .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
    @media (max-width: 1024px) { .grid-2 { grid-template-columns: 1fr; } }
    table { width: 100%; border-collapse: collapse; font-variant-numeric: tabular-nums; }
    th, td {
      text-align: left;
      padding: 6px 8px;
      border-bottom: 1px solid var(--border);
      white-space: nowrap;
    }
    th { color: var(--muted); font-weight: 600; font-size: 11px; text-transform: uppercase; }
    .sev { padding: 2px 7px; border-radius: 4px; font-size: 11px; font-weight: 700; }
    .sev-HIGH { background: rgba(239, 68, 68, 0.22); color: #fca5a5; }
    .sev-MEDIUM { background: rgba(249, 115, 22, 0.22); color: #fdba74; }
    .sev-LOW { background: rgba(234, 179, 8, 0.2); color: #fde047; }
    footer {
      text-align: center;
      color: var(--muted);
      font-size: 11px;
      padding: 8px 20px 18px;
    }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <span>Finnhub Real-Time Quant & MLOps Platform</span>
      <span id="healthBadge" class="badge">Connecting...</span>
    </div>
    <div class="controls">
      <label for="symbolSelect">Symbol:</label>
      <select id="symbolSelect"></select>
      <label for="limitSelect">Window:</label>
      <select id="limitSelect">
        <option value="20">20 bars</option>
        <option value="45" selected>45 bars</option>
        <option value="90">90 bars</option>
      </select>
      <label for="refreshSelect">Refresh:</label>
      <select id="refreshSelect">
        <option value="2000">2s</option>
        <option value="5000" selected>5s</option>
        <option value="10000">10s</option>
        <option value="0">Paused</option>
      </select>
      <button id="refreshBtn" type="button">Refresh Now</button>
      <a class="btn-link" href="/docs" target="_blank" rel="noreferrer">OpenAPI Docs</a>
    </div>
  </header>

  <nav class="nav-tabs">
    <button class="tab-btn active" data-tab="live">Live Market & Streaming</button>
    <button class="tab-btn" data-tab="ml">ML Benchmarks & Forecast</button>
    <button class="tab-btn" data-tab="odysseus">Odysseus Statistical & Sensitivity</button>
  </nav>

  <main>
    <div id="tab-live" class="tab-view active">
      <section id="tickerStrip" class="ticker-strip"></section>

      <section class="ml-strip">
        <div class="ml-card">
          <div class="ml-label">Market Regime (ML Quant)</div>
          <div class="ml-value" id="mlRegime">--</div>
          <div class="ml-sub" id="mlModelName">Volatility model: --</div>
        </div>
        <div class="ml-card">
          <div class="ml-label">Forecasted 5m Volatility</div>
          <div class="ml-value" id="mlPredVol">--</div>
          <div class="ml-sub" id="mlRealizedVol">Realized 5m vol: --</div>
        </div>
        <div class="ml-card">
          <div class="ml-label">Isolation Forest vs Z-Score</div>
          <div class="ml-value" id="mlAnomScore">--</div>
          <div class="ml-sub" id="mlZBase">Z-Score baseline: --</div>
        </div>
        <div class="ml-card">
          <div class="ml-label">Top Feature Drivers</div>
          <div class="ml-sub" id="mlDrivers" style="margin-top:6px; color:#e5e7eb">--</div>
        </div>
      </section>

      <section class="chart-panel">
        <div class="panel-head">
          <div class="panel-title" id="chartTitle">1-Minute OHLCV + VWAP</div>
          <div class="legend">
            <span><i class="dot" style="background: var(--bull)"></i>Bull Candle</span>
            <span><i class="dot" style="background: var(--bear)"></i>Bear Candle</span>
            <span><i class="dot" style="background: var(--vwap)"></i>VWAP</span>
            <span id="lastUpdated">Last update: --</span>
          </div>
        </div>
        <div class="canvas-wrap">
          <canvas id="ohlcvCanvas"></canvas>
          <div id="chartTooltip" class="tooltip"></div>
        </div>
      </section>

      <section class="grid-2">
        <div class="table-box">
          <div class="panel-head">
            <div class="panel-title" id="anomalyTitle">Z-Score Statistical Anomalies</div>
          </div>
          <table>
            <thead>
              <tr>
                <th>Detected (UTC)</th>
                <th>Severity</th>
                <th>Z-Score</th>
                <th>Price</th>
                <th>Baseline VWAP</th>
              </tr>
            </thead>
            <tbody id="anomalyBody"></tbody>
          </table>
        </div>

        <div class="table-box">
          <div class="panel-head">
            <div class="panel-title" id="tradesTitle">Latest Normalized Ticks</div>
          </div>
          <table>
            <thead>
              <tr>
                <th>Event Time (UTC)</th>
                <th>Price</th>
                <th>Volume</th>
                <th>Source</th>
              </tr>
            </thead>
            <tbody id="tradesBody"></tbody>
          </table>
        </div>
      </section>
    </div>

    <div id="tab-ml" class="tab-view">
      <section class="ml-strip" id="mlBenchCards"></section>
      <section class="grid-2">
        <div class="chart-panel">
          <div class="panel-head">
            <div class="panel-title">Z-Score Baseline vs Isolation Forest (Test Metrics)</div>
          </div>
          <div class="canvas-sm"><canvas id="benchCanvas"></canvas></div>
        </div>
        <div class="table-box">
          <div class="panel-head">
            <div class="panel-title">Volatility Forecasting Benchmark (Walk-Forward CV)</div>
          </div>
          <table>
            <thead>
              <tr>
                <th>Model</th>
                <th>Test RMSE</th>
                <th>Test MAE</th>
                <th>Financial QLIKE</th>
              </tr>
            </thead>
            <tbody id="volBenchBody"></tbody>
          </table>
        </div>
      </section>
      <section class="table-box">
        <div class="panel-head">
          <div class="panel-title" id="mlHistoryTitle">Live ML Scoring History</div>
        </div>
        <table>
          <thead>
            <tr>
              <th>Window (UTC)</th>
              <th>Regime</th>
              <th>Pred Vol (bps)</th>
              <th>Realized 5m</th>
              <th>IForest Score</th>
              <th>Flagged</th>
              <th>Z-Score</th>
            </tr>
          </thead>
          <tbody id="mlHistoryBody"></tbody>
        </table>
      </section>
    </div>

    <div id="tab-odysseus" class="tab-view">
      <section class="ml-strip" id="odysseusCards"></section>
      <section class="grid-2">
        <div class="chart-panel">
          <div class="panel-head">
            <div class="panel-title">Interactive Mathematical & Statistical Sensitivity</div>
            <select id="sensSelector">
              <option value="zscore_iforest">Z-Score vs Isolation Forest Sweep</option>
              <option value="psi_shock">PSI Drift Shock Power Curve</option>
              <option value="cqr">Conformal Prediction (CQR) Coverage</option>
              <option value="mahalanobis">Mahalanobis D2 Alpha Sweep</option>
            </select>
          </div>
          <div class="canvas-sm"><canvas id="sensCanvas"></canvas></div>
        </div>
        <div class="chart-panel">
          <div class="panel-head">
            <div class="panel-title">Multicollinearity Audit (VIF) & PCA Kaiser</div>
          </div>
          <div class="canvas-sm"><canvas id="vifCanvas"></canvas></div>
        </div>
      </section>
      <section class="grid-2">
        <div class="table-box">
          <div class="panel-head">
            <div class="panel-title">Univariate 10-Step Audit (Skewness & Outliers)</div>
          </div>
          <table>
            <thead>
              <tr>
                <th>Feature</th>
                <th>Median</th>
                <th>IQR</th>
                <th>Skewness</th>
                <th>Tukey Out</th>
                <th>Robust Rule</th>
              </tr>
            </thead>
            <tbody id="descBody"></tbody>
          </table>
        </div>
        <div class="table-box">
          <div class="panel-head">
            <div class="panel-title">Train vs Test Drift (PSI + KS + Wasserstein W1)</div>
          </div>
          <table>
            <thead>
              <tr>
                <th>Feature</th>
                <th>PSI</th>
                <th>KS Stat</th>
                <th>KS p-val</th>
                <th>Wasserstein W1</th>
                <th>Drift Alert</th>
              </tr>
            </thead>
            <tbody id="driftBody"></tbody>
          </table>
        </div>
      </section>
    </div>
  </main>

  <footer>
    Kafka KRaft · Spark foreachPartition · Cassandra TWCS · Odysseus Audit · MLflow · FastAPI
  </footer>

  <script>
    const state = {
      symbols: [],
      activeSymbol: "AAPL",
      candles: [],
      timerId: null,
      ws: null,
      barsMeta: [],
      bench: null,
      audit: null
    };

    const fmtPrice = (v) => v == null ? "--" : Number(v).toLocaleString("en-US", {
      minimumFractionDigits: 2, maximumFractionDigits: 4
    });
    const fmtNum = (v, d = 2) => v == null ? "--" : Number(v).toLocaleString("en-US", {
      minimumFractionDigits: d, maximumFractionDigits: d
    });

    async function fetchJson(url) {
      const res = await fetch(url);
      if (!res.ok) throw new Error(`${url} -> ${res.status}`);
      return res.json();
    }

    function setupTabs() {
      document.querySelectorAll(".tab-btn").forEach((btn) => {
        btn.onclick = () => {
          document.querySelectorAll(".tab-btn").forEach((b) => b.classList.remove("active"));
          document.querySelectorAll(".tab-view").forEach((v) => v.classList.remove("active"));
          btn.classList.add("active");
          document.getElementById("tab-" + btn.dataset.tab).classList.add("active");
          if (btn.dataset.tab === "ml") loadMlBenchmarkView();
          if (btn.dataset.tab === "odysseus") loadOdysseusView();
        };
      });
    }

    function renderTickerStrip(summary) {
      const el = document.getElementById("tickerStrip");
      el.innerHTML = "";
      summary.forEach((row) => {
        const card = document.createElement("div");
        card.className = "ticker-card" + (row.symbol === state.activeSymbol ? " active" : "");
        const anom = row.recent_anomalies || 0;
        const pillCls = anom >= 5 ? "high" : (anom >= 1 ? "warn" : "");
        card.innerHTML = `
          <div class="ticker-top">
            <span class="sym">${row.symbol}</span>
            <span class="anom-pill ${pillCls}">${anom} anom</span>
          </div>
          <div class="price-big">$${fmtPrice(row.close_price)}</div>
          <div class="ticker-meta">
            <span>VWAP $${fmtPrice(row.vwap)}</span>
            <span>Vol ${fmtNum(row.total_volume, 1)}</span>
          </div>
        `;
        card.onclick = () => selectSymbol(row.symbol);
        el.appendChild(card);
      });
    }

    function setupCanvas(id) {
      const canvas = document.getElementById(id);
      const dpr = window.devicePixelRatio || 1;
      const rect = canvas.getBoundingClientRect();
      canvas.width = Math.max(300, Math.floor(rect.width * dpr));
      canvas.height = Math.max(180, Math.floor(rect.height * dpr));
      const ctx = canvas.getContext("2d");
      ctx.scale(dpr, dpr);
      ctx.clearRect(0, 0, rect.width, rect.height);
      return { ctx, W: rect.width, H: rect.height };
    }

    function drawCandles(candles) {
      const { ctx, W, H } = setupCanvas("ohlcvCanvas");
      const ordered = [...candles].sort((a, b) =>
        new Date(a.window_start) - new Date(b.window_start)
      );
      state.candles = ordered;
      state.barsMeta = [];

      if (!ordered.length) {
        ctx.fillStyle = "#9ca3af";
        ctx.font = "13px sans-serif";
        ctx.fillText("Waiting for 1-minute OHLCV candles from Spark...", 24, H / 2);
        return;
      }

      const pad = { top: 14, right: 70, bottom: 26, left: 14 };
      const plotW = W - pad.left - pad.right;
      const priceH = (H - pad.top - pad.bottom) * 0.76;
      const volTop = pad.top + priceH + 10;
      const volH = H - pad.bottom - volTop;

      let minP = Infinity, maxP = -Infinity, maxV = 0;
      ordered.forEach((c) => {
        minP = Math.min(minP, c.low_price, c.vwap);
        maxP = Math.max(maxP, c.high_price, c.vwap);
        maxV = Math.max(maxV, c.total_volume || 0);
      });
      const span = Math.max(maxP - minP, minP * 0.002, 0.01);
      minP -= span * 0.08;
      maxP += span * 0.08;
      const yPrice = (p) => pad.top + ((maxP - p) / (maxP - minP)) * priceH;

      ctx.strokeStyle = "#1f2937";
      ctx.fillStyle = "#9ca3af";
      ctx.font = "11px monospace";
      for (let i = 0; i <= 4; i++) {
        const val = minP + ((maxP - minP) * (4 - i)) / 4;
        const y = pad.top + (priceH * i) / 4;
        ctx.beginPath();
        ctx.moveTo(pad.left, y);
        ctx.lineTo(pad.left + plotW, y);
        ctx.stroke();
        ctx.fillText(fmtPrice(val), pad.left + plotW + 6, y + 4);
      }

      const step = plotW / ordered.length;
      const barW = Math.max(4, Math.min(18, step * 0.62));
      ordered.forEach((c, idx) => {
        const cx = pad.left + step * idx + step / 2;
        const bull = c.close_price >= c.open_price;
        const color = bull ? "#22c55e" : "#ef4444";

        ctx.strokeStyle = color;
        ctx.lineWidth = 1.4;
        ctx.beginPath();
        ctx.moveTo(cx, yPrice(c.high_price));
        ctx.lineTo(cx, yPrice(c.low_price));
        ctx.stroke();

        const yOpen = yPrice(c.open_price);
        const yClose = yPrice(c.close_price);
        ctx.fillStyle = color;
        const bodyH = Math.max(2, Math.abs(yClose - yOpen));
        ctx.fillRect(cx - barW / 2, Math.min(yOpen, yClose), barW, bodyH);

        if (maxV > 0) {
          const vh = ((c.total_volume || 0) / maxV) * volH;
          ctx.fillStyle = bull ? "rgba(34, 197, 94, 0.35)" : "rgba(239, 68, 68, 0.35)";
          ctx.fillRect(cx - barW / 2, volTop + volH - vh, barW, vh);
        }
        if (idx % Math.max(1, Math.floor(ordered.length / 6)) === 0) {
          ctx.fillStyle = "#9ca3af";
          ctx.fillText((c.window_start || "").slice(11, 16), cx - 15, H - 6);
        }
        state.barsMeta.push({ x: cx, halfStep: step / 2, candle: c });
      });

      ctx.strokeStyle = "#f59e0b";
      ctx.lineWidth = 2;
      ctx.setLineDash([5, 4]);
      ctx.beginPath();
      ordered.forEach((c, idx) => {
        const cx = pad.left + step * idx + step / 2;
        const vy = yPrice(c.vwap);
        if (idx === 0) ctx.moveTo(cx, vy);
        else ctx.lineTo(cx, vy);
      });
      ctx.stroke();
      ctx.setLineDash([]);
    }

    function renderAnomalies(rows) {
      const body = document.getElementById("anomalyBody");
      if (!rows.length) {
        body.innerHTML =
          '<tr><td colspan="5" style="color:#9ca3af">No anomalies detected yet.</td></tr>';
        return;
      }
      body.innerHTML = rows.slice(0, 12).map((r) => `
        <tr>
          <td>${(r.detected_at || "").replace("T", " ").slice(0, 19)}</td>
          <td><span class="sev sev-${r.severity}">${r.severity}</span></td>
          <td>${fmtNum(r.z_score, 2)}</td>
          <td>$${fmtPrice(r.price)}</td>
          <td>$${fmtPrice(r.baseline_vwap)}</td>
        </tr>
      `).join("");
    }

    function renderTrades(rows) {
      const body = document.getElementById("tradesBody");
      if (!rows.length) {
        body.innerHTML = '<tr><td colspan="4" style="color:#9ca3af">Waiting for ticks...</td></tr>';
        return;
      }
      body.innerHTML = rows.slice(0, 12).map((r) => `
        <tr>
          <td>${(r.event_time || "").replace("T", " ").slice(0, 19)}</td>
          <td>$${fmtPrice(r.price)}</td>
          <td>${fmtNum(r.volume, 4)}</td>
          <td>${r.source || "--"}</td>
        </tr>
      `).join("");
    }

    function renderMlInsights(ml) {
      if (!ml) {
        document.getElementById("mlRegime").textContent = "Warming up";
        document.getElementById("mlPredVol").textContent = "--";
        document.getElementById("mlAnomScore").textContent = "--";
        document.getElementById("mlDrivers").textContent = "Waiting for bars...";
        return;
      }
      const regColor = ml.market_regime === "HIGH_VOL_STRESS"
        ? "#ef4444"
        : (ml.market_regime === "LOW_VOL_CONSOLIDATION" ? "#22c55e" : "#38bdf8");
      const regEl = document.getElementById("mlRegime");
      regEl.textContent = ml.market_regime;
      regEl.style.color = regColor;
      document.getElementById("mlModelName").textContent =
        `Model: ${ml.volatility_model} (${ml.model_version})`;
      document.getElementById("mlPredVol").textContent =
        `${fmtNum(ml.predicted_vol_bps, 2)} bps`;
      const lowBps = fmtNum((ml.cqr_low_5m || 0) * 10000, 1);
      const highBps = fmtNum((ml.cqr_high_5m || 0) * 10000, 1);
      const realBps = fmtNum((ml.realized_vol_5m || 0) * 10000, 1);
      document.getElementById("mlRealizedVol").textContent =
        `Realized: ${realBps} | CQR95: [${lowBps}, ${highBps}] bps`;
      const anomEl = document.getElementById("mlAnomScore");
      anomEl.textContent = `${fmtNum(ml.ml_anomaly_score, 4)} ` +
        (ml.is_ml_anomaly ? "[ANOMALY]" : "[NORMAL]");
      anomEl.style.color = ml.is_ml_anomaly ? "#f97316" : "#22c55e";
      document.getElementById("mlZBase").textContent =
        `Z-Score baseline: ${fmtNum(ml.zscore_baseline_score, 2)}`;
      const drivers = (ml.top_drivers || [])
        .map((d) => `${d.feature}: z=${d.z_contribution}`)
        .join(" | ");
      document.getElementById("mlDrivers").textContent = drivers || "--";
    }

    function drawGroupedBars(canvasId, labels, s1, s2, l1, l2, c1, c2) {
      const { ctx, W, H } = setupCanvas(canvasId);
      const pad = { top: 24, right: 20, bottom: 32, left: 46 };
      const plotW = W - pad.left - pad.right;
      const plotH = H - pad.top - pad.bottom;
      const maxVal = Math.max(1.0, ...s1, ...s2);

      ctx.strokeStyle = "#1f2937";
      ctx.fillStyle = "#9ca3af";
      ctx.font = "11px monospace";
      for (let i = 0; i <= 4; i++) {
        const y = pad.top + (plotH * i) / 4;
        ctx.beginPath();
        ctx.moveTo(pad.left, y);
        ctx.lineTo(pad.left + plotW, y);
        ctx.stroke();
        ctx.fillText(fmtNum(maxVal * (1 - i / 4), 2), 6, y + 4);
      }

      const step = plotW / labels.length;
      const bw = Math.min(28, step * 0.28);
      labels.forEach((lbl, i) => {
        const cx = pad.left + step * i + step / 2;
        const h1 = (s1[i] / maxVal) * plotH;
        const h2 = (s2[i] / maxVal) * plotH;
        ctx.fillStyle = c1;
        ctx.fillRect(cx - bw - 2, pad.top + plotH - h1, bw, h1);
        ctx.fillStyle = c2;
        ctx.fillRect(cx + 2, pad.top + plotH - h2, bw, h2);
        ctx.fillStyle = "#e5e7eb";
        ctx.fillText(lbl, cx - bw, H - 10);
      });
      ctx.fillStyle = c1;
      ctx.fillText(l1, pad.left, 14);
      ctx.fillStyle = c2;
      ctx.fillText(l2, pad.left + 150, 14);
    }

    async function loadMlBenchmarkView() {
      const sym = encodeURIComponent(state.activeSymbol);
      const [bench, pred] = await Promise.all([
        state.bench || fetchJson("/api/v1/ml/benchmark"),
        fetchJson(`/api/v1/ml/predict/${sym}?limit=20`)
      ]);
      state.bench = bench;
      const z = bench.anomaly_benchmark?.zscore_baseline || {};
      const ifo = bench.anomaly_benchmark?.isolation_forest || {};
      const vol = bench.volatility_forecasting || {};

      document.getElementById("mlBenchCards").innerHTML = `
        <div class="ml-card">
          <div class="ml-label">Isolation Forest PR-AUC</div>
          <div class="ml-value" style="color:#22c55e">${fmtNum(ifo.pr_auc, 4)}</div>
          <div class="ml-sub">vs Z-Score PR-AUC: ${fmtNum(z.pr_auc, 4)}</div>
        </div>
        <div class="ml-card">
          <div class="ml-label">Isolation Forest F1</div>
          <div class="ml-value" style="color:#38bdf8">${fmtNum(ifo.f1, 4)}</div>
          <div class="ml-sub">
            Precision ${fmtNum(ifo.precision, 3)} | Recall ${fmtNum(ifo.recall, 3)}
          </div>
        </div>
        <div class="ml-card">
          <div class="ml-label">Volatility Winner</div>
          <div class="ml-value">${vol.selected_model || "--"}</div>
          <div class="ml-sub">Test RMSE: ${fmtNum(vol.ml_model?.rmse, 6)}</div>
        </div>
        <div class="ml-card">
          <div class="ml-label">QLIKE Loss Reduction</div>
          <div class="ml-value" style="color:#22c55e">${fmtNum(vol.ml_model?.qlike, 4)}</div>
          <div class="ml-sub">
            vs EWMA Baseline: ${fmtNum(vol.baseline_ewma_persistence?.qlike, 2)}
          </div>
        </div>
      `;

      const keys = ["precision", "recall", "f1", "pr_auc"];
      drawGroupedBars(
        "benchCanvas",
        ["Precision", "Recall", "F1", "PR-AUC"],
        keys.map((k) => z[k] || 0),
        keys.map((k) => ifo[k] || 0),
        "Z-Score Baseline",
        "Isolation Forest",
        "#64748b",
        "#22c55e"
      );

      document.getElementById("volBenchBody").innerHTML = `
        <tr>
          <td>EWMA Persistence Baseline</td>
          <td>${fmtNum(vol.baseline_ewma_persistence?.rmse, 6)}</td>
          <td>${fmtNum(vol.baseline_ewma_persistence?.mae, 6)}</td>
          <td>${fmtNum(vol.baseline_ewma_persistence?.qlike, 4)}</td>
        </tr>
        <tr>
          <td><strong>${vol.selected_model || "ML"}</strong></td>
          <td><strong>${fmtNum(vol.ml_model?.rmse, 6)}</strong></td>
          <td><strong>${fmtNum(vol.ml_model?.mae, 6)}</strong></td>
          <td><strong>${fmtNum(vol.ml_model?.qlike, 4)}</strong></td>
        </tr>
      `;

      document.getElementById("mlHistoryTitle").textContent =
        `${state.activeSymbol} — Live ML Scoring History`;
      document.getElementById("mlHistoryBody").innerHTML = (pred.history || [])
        .slice(0, 15)
        .map((r) => `
          <tr>
            <td>${(r.window_start || "").replace("T", " ").slice(0, 16)}</td>
            <td>${r.market_regime}</td>
            <td>${fmtNum(r.predicted_vol_bps, 2)}</td>
            <td>${fmtNum((r.realized_vol_5m || 0) * 10000, 2)} bps</td>
            <td>${fmtNum(r.ml_anomaly_score, 4)}</td>
            <td>${r.is_ml_anomaly ? "YES" : "NO"}</td>
            <td>${fmtNum(r.zscore_baseline_score, 2)}</td>
          </tr>
        `).join("");
    }

    function drawLineChart(canvasId, xs, ys1, ys2, l1, l2) {
      const { ctx, W, H } = setupCanvas(canvasId);
      const pad = { top: 24, right: 20, bottom: 28, left: 50 };
      const plotW = W - pad.left - pad.right;
      const plotH = H - pad.top - pad.bottom;
      const allY = [...ys1, ...(ys2 || [])];
      const maxY = Math.max(1e-6, ...allY) * 1.1;
      const minY = Math.min(0, ...allY);

      ctx.strokeStyle = "#1f2937";
      ctx.fillStyle = "#9ca3af";
      ctx.font = "11px monospace";
      for (let i = 0; i <= 4; i++) {
        const y = pad.top + (plotH * i) / 4;
        ctx.beginPath();
        ctx.moveTo(pad.left, y);
        ctx.lineTo(pad.left + plotW, y);
        ctx.stroke();
        ctx.fillText(fmtNum(maxY - ((maxY - minY) * i) / 4, 3), 4, y + 4);
      }

      const plotLine = (arr, color) => {
        ctx.strokeStyle = color;
        ctx.lineWidth = 2;
        ctx.beginPath();
        arr.forEach((v, idx) => {
          const x = pad.left + (plotW * idx) / Math.max(1, arr.length - 1);
          const y = pad.top + ((maxY - v) / Math.max(1e-9, maxY - minY)) * plotH;
          if (idx === 0) ctx.moveTo(x, y);
          else ctx.lineTo(x, y);
        });
        ctx.stroke();
      };

      plotLine(ys1, "#38bdf8");
      if (ys2 && ys2.length) plotLine(ys2, "#22c55e");

      xs.forEach((lbl, idx) => {
        const x = pad.left + (plotW * idx) / Math.max(1, xs.length - 1);
        ctx.fillStyle = "#9ca3af";
        ctx.fillText(String(lbl), x - 12, H - 8);
      });
      ctx.fillStyle = "#38bdf8";
      ctx.fillText(l1, pad.left, 14);
      if (l2) {
        ctx.fillStyle = "#22c55e";
        ctx.fillText(l2, pad.left + 170, 14);
      }
    }

    function renderSensitivityChart() {
      if (!state.audit) return;
      const sens = state.audit.sensitivity_analysis;
      const mode = document.getElementById("sensSelector").value;
      if (mode === "zscore_iforest") {
        const z = sens.zscore_threshold_sweep || [];
        const ifo = sens.iforest_contamination_sweep || [];
        drawLineChart(
          "sensCanvas",
          z.map((r) => "z=" + r.threshold),
          z.map((r) => r.f1),
          ifo.map((r) => r.f1),
          "Z-Score F1 (z=1.5..4.0)",
          "IForest F1 (c=0.03..0.38)"
        );
      } else if (mode === "psi_shock") {
        const s = sens.psi_shock_sweep || [];
        drawLineChart(
          "sensCanvas",
          s.map((r) => "x" + r.scale_multiplier),
          s.map((r) => r.psi),
          s.map(() => 0.25),
          "PSI under Volatility Shock",
          "Odysseus Critical (0.25)"
        );
      } else if (mode === "cqr") {
        const c = sens.conformal_cqr_sweep || [];
        drawLineChart(
          "sensCanvas",
          c.map((r) => (r.target_coverage * 100) + "%"),
          c.map((r) => r.empirical_test_coverage),
          c.map((r) => r.target_coverage),
          "Empirical CQR Coverage",
          "Target Coverage (1-alpha)"
        );
      } else {
        const m = sens.mahalanobis_alpha_sweep || [];
        drawLineChart(
          "sensCanvas",
          m.map((r) => r.alpha),
          m.map((r) => r.outliers_pct),
          null,
          "Mahalanobis Outliers (%)",
          null
        );
      }
    }

    async function loadOdysseusView() {
      const audit = state.audit || await fetchJson("/api/v1/ml/audit");
      state.audit = audit;
      const mv = audit.multivariate_diagnostics || {};
      const ci = audit.sensitivity_analysis?.bootstrap_95ci || {};

      document.getElementById("odysseusCards").innerHTML = `
        <div class="ml-card">
          <div class="ml-label">Mardia Multivariate Normality</div>
          <div class="ml-value" style="color:#ef4444">Rejected (p=0.0)</div>
          <div class="ml-sub">
            Skew b1p=${mv.mardia?.skewness_b1p} | Kurt=${mv.mardia?.kurtosis_b2p}
          </div>
        </div>
        <div class="ml-card">
          <div class="ml-label">KMO & Bartlett Sphericity</div>
          <div class="ml-value" style="color:#22c55e">KMO ${mv.kmo_overall}</div>
          <div class="ml-sub">
            Kaiser PCs: ${mv.pca?.kaiser_components} | Box's M p=${fmtNum(mv.box_m?.p_value, 4)}
          </div>
        </div>
        <div class="ml-card">
          <div class="ml-label">Mahalanobis (alpha=0.001)</div>
          <div class="ml-value">${mv.mahalanobis?.outliers_pct}% outliers</div>
          <div class="ml-sub">
            ${mv.mahalanobis?.outliers_count} rows &gt; chi2=${mv.mahalanobis?.critical_chi2}
          </div>
        </div>
        <div class="ml-card">
          <div class="ml-label">Bootstrap 95% CI (B=1000)</div>
          <div class="ml-value" style="color:#38bdf8">
            IF [${(ci.iforest_pr_auc_ci95 || []).join(", ")}]
          </div>
          <div class="ml-sub">Z-Score [${(ci.zscore_pr_auc_ci95 || []).join(", ")}]</div>
        </div>
      `;

      const vifs = mv.collinearity?.vif || {};
      const vKeys = Object.keys(vifs);
      drawGroupedBars(
        "vifCanvas",
        vKeys.map((k) => k.slice(0, 10)),
        vKeys.map((k) => vifs[k]),
        vKeys.map(() => 10.0),
        "Feature VIF",
        "Severe Threshold (VIF=10)",
        "#f97316",
        "#ef4444"
      );

      document.getElementById("descBody").innerHTML = (audit.descriptive_statistics || [])
        .map((r) => `
          <tr>
            <td>${r.feature}</td>
            <td>${fmtNum(r.median, 5)}</td>
            <td>${fmtNum(r.iqr, 5)}</td>
            <td>${fmtNum(r.skewness, 3)}</td>
            <td>${r.tukey_outliers}</td>
            <td>${r.use_robust_stats ? "Median/IQR" : "Standard"}</td>
          </tr>
        `).join("");

      document.getElementById("driftBody").innerHTML =
        (audit.inferential_analysis?.train_test_drift || []).map((r) => `
          <tr>
            <td>${r.feature}</td>
            <td>${fmtNum(r.psi, 4)}</td>
            <td>${fmtNum(r.ks_stat, 4)}</td>
            <td>${Number(r.ks_p).toExponential(2)}</td>
            <td>${fmtNum(r.wasserstein_w1, 6)}</td>
            <td><span class="sev ${r.odysseus_drift_alert ? "sev-HIGH" : "sev-LOW"}">
              ${r.odysseus_drift_alert ? "DRIFT" : "STABLE"}
            </span></td>
          </tr>
        `).join("");

      renderSensitivityChart();
    }

    function applySnapshot(data) {
      const badge = document.getElementById("healthBadge");
      const connected = Boolean(data.cassandra_connected);
      const viaWs = state.ws && state.ws.readyState === WebSocket.OPEN;
      badge.textContent = connected
        ? (viaWs ? "Cassandra + WS Live" : "Cassandra Connected")
        : "Degraded";
      badge.className = "badge" + (connected ? "" : " degraded");

      document.getElementById("chartTitle").textContent =
        `${state.activeSymbol} — 1-Minute OHLCV + VWAP`;
      document.getElementById("anomalyTitle").textContent =
        `${state.activeSymbol} — Z-Score Statistical Anomalies`;
      document.getElementById("tradesTitle").textContent =
        `${state.activeSymbol} — Latest Normalized Ticks`;

      renderTickerStrip(data.summary || []);
      drawCandles(data.candles || []);
      renderAnomalies(data.anomalies || []);
      renderTrades(data.trades || []);
      renderMlInsights(data.ml_latest);
      document.getElementById("lastUpdated").textContent =
        "Last update: " + new Date().toISOString().slice(11, 19) + " UTC";
    }

    async function refreshData() {
      const sym = encodeURIComponent(state.activeSymbol);
      const limit = document.getElementById("limitSelect").value;
      try {
        const [health, summary, ohlcv, anomalies, trades, mlPred] = await Promise.all([
          fetchJson("/health"),
          fetchJson("/api/v1/market/summary"),
          fetchJson(`/api/v1/ohlcv/${sym}?limit=${limit}`),
          fetchJson(`/api/v1/anomalies/${sym}?limit=20`),
          fetchJson(`/api/v1/trades/${sym}?limit=20`),
          fetchJson(`/api/v1/ml/predict/${sym}?limit=${limit}`)
        ]);
        applySnapshot({
          cassandra_connected: health.cassandra_connected,
          summary,
          candles: ohlcv.candles || [],
          anomalies: anomalies.anomalies || [],
          trades: trades.trades || [],
          ml_latest: mlPred.latest || null
        });
      } catch (err) {
        const badge = document.getElementById("healthBadge");
        badge.textContent = "API Error";
        badge.className = "badge degraded";
        console.error(err);
      }
    }

    function connectWebSocket() {
      if (state.ws) {
        state.ws.close();
        state.ws = null;
      }
      const ms = Number(document.getElementById("refreshSelect").value);
      if (ms === 0) return;

      const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
      const sym = encodeURIComponent(state.activeSymbol);
      const limit = document.getElementById("limitSelect").value;
      const intervalSec = Math.max(1, ms / 1000);
      const wsUrl =
        `${proto}//${window.location.host}/ws/market` +
        `?symbol=${sym}&limit=${limit}&interval_sec=${intervalSec}`;

      const ws = new WebSocket(wsUrl);
      state.ws = ws;
      ws.onmessage = (ev) => {
        try {
          const payload = JSON.parse(ev.data);
          if (payload.type === "snapshot" && payload.symbol === state.activeSymbol) {
            applySnapshot(payload);
          }
        } catch (e) { console.error(e); }
      };
      ws.onclose = () => {
        if (state.ws === ws) state.ws = null;
        scheduleRefresh();
      };
    }

    function selectSymbol(sym) {
      state.activeSymbol = sym;
      document.getElementById("symbolSelect").value = sym;
      const limit = Number(document.getElementById("limitSelect").value);
      if (state.ws && state.ws.readyState === WebSocket.OPEN) {
        state.ws.send(JSON.stringify({ symbol: sym, limit }));
      } else {
        refreshData();
      }
    }

    function scheduleRefresh() {
      if (state.timerId) {
        clearInterval(state.timerId);
        state.timerId = null;
      }
      const ms = Number(document.getElementById("refreshSelect").value);
      if (ms === 0) {
        if (state.ws) state.ws.close();
        return;
      }
      if (state.ws && state.ws.readyState === WebSocket.OPEN) return;
      state.timerId = setInterval(refreshData, ms);
    }

    async function init() {
      setupTabs();
      const symData = await fetchJson("/api/v1/symbols");
      state.symbols = symData.symbols || ["AAPL"];
      state.activeSymbol = state.symbols[0];
      const sel = document.getElementById("symbolSelect");
      sel.innerHTML = state.symbols.map((s) => `<option value="${s}">${s}</option>`).join("");
      sel.onchange = () => selectSymbol(sel.value);
      document.getElementById("limitSelect").onchange = () => selectSymbol(state.activeSymbol);
      document.getElementById("refreshSelect").onchange = () => {
        connectWebSocket();
        scheduleRefresh();
      };
      document.getElementById("refreshBtn").onclick = refreshData;
      document.getElementById("sensSelector").onchange = renderSensitivityChart;

      const canvas = document.getElementById("ohlcvCanvas");
      const tooltip = document.getElementById("chartTooltip");
      canvas.addEventListener("mousemove", (ev) => {
        const rect = canvas.getBoundingClientRect();
        const x = ev.clientX - rect.left;
        const hit = state.barsMeta.find((b) => Math.abs(x - b.x) <= b.halfStep);
        if (!hit) { tooltip.style.display = "none"; return; }
        const c = hit.candle;
        tooltip.innerHTML = `
          <div><strong>${(c.window_start || "").replace("T", " ").slice(0, 16)} UTC</strong></div>
          <div>Open: $${fmtPrice(c.open_price)}</div>
          <div>High: $${fmtPrice(c.high_price)}</div>
          <div>Low: $${fmtPrice(c.low_price)}</div>
          <div>Close: $${fmtPrice(c.close_price)}</div>
          <div style="color:#f59e0b">VWAP: $${fmtPrice(c.vwap)}</div>
          <div>Vol: ${fmtNum(c.total_volume, 2)} (${c.trade_count} ticks)</div>
        `;
        tooltip.style.left = Math.min(rect.width - 190, Math.max(8, x + 12)) + "px";
        tooltip.style.top = "12px";
        tooltip.style.display = "block";
      });
      canvas.addEventListener("mouseleave", () => { tooltip.style.display = "none"; });
      window.addEventListener("resize", () => drawCandles(state.candles));

      await refreshData();
      connectWebSocket();
    }

    init();
  </script>
</body>
</html>
"""
