const express = require("express");
const path = require("path");
const crypto = require("crypto");
const fs = require("fs");
const WebSocket = require("ws");

const app = express();
const PORT = process.env.PORT || 3000;
const KALSHI_BASE = "https://external-api.kalshi.com/trade-api/v2";
const KALSHI_WS = "wss://external-api-ws.kalshi.com/trade-api/ws/v2";
const BINANCE_BASE = "https://data-api.binance.vision/api/v3";
const SERIES = "KXBTC15M";
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, "data");
const LEDGER_FILE = path.join(DATA_DIR, "verdant-predictions.json");
let predictionLedger = [];
let ledgerPersistent = false;
function loadLedger() {
  try { fs.mkdirSync(DATA_DIR, { recursive: true }); predictionLedger = JSON.parse(fs.readFileSync(LEDGER_FILE, "utf8")); if (!Array.isArray(predictionLedger)) predictionLedger = []; ledgerPersistent = Boolean(process.env.DATA_DIR); }
  catch (error) { if (error.code !== "ENOENT") console.error("Prediction ledger load issue:", error.message); predictionLedger = []; try { fs.mkdirSync(DATA_DIR, { recursive: true }); ledgerPersistent = Boolean(process.env.DATA_DIR); } catch (_) { ledgerPersistent = false; } }
}
function saveLedger() {
  try { fs.mkdirSync(DATA_DIR, { recursive: true }); const tmp = LEDGER_FILE + ".tmp"; fs.writeFileSync(tmp, JSON.stringify(predictionLedger, null, 2)); fs.renameSync(tmp, LEDGER_FILE); ledgerPersistent = Boolean(process.env.DATA_DIR); }
  catch (error) { ledgerPersistent = false; console.error("Prediction ledger save failed:", error.message); }
}
function predictionSummary() {
  const resolved = predictionLedger.filter(p => p.status === "resolved");
  const correct = resolved.filter(p => p.correct).length;
  const rate = rows => rows.length ? 100 * rows.filter(p => p.correct).length / rows.length : null;
  const recent = resolved.slice().sort((a,b) => new Date(b.resolved_at)-new Date(a.resolved_at)).slice(0,10);
  const ups = resolved.filter(p => p.direction === "UP"), downs = resolved.filter(p => p.direction === "DOWN");
  return { resolved: resolved.length, correct, incorrect: resolved.length-correct, pending: predictionLedger.filter(p => p.status === "pending").length, win_rate: rate(resolved), last10_rate: rate(recent), up_rate: rate(ups), down_rate: rate(downs) };
}
async function resolvePredictions() {
  const due = predictionLedger.filter(p => p.status === "pending" && p.close_time && Date.now() > new Date(p.close_time).getTime() + 15000).slice(0,30);
  for (const p of due) {
    try {
      const data = await getJson(`${KALSHI_BASE}/markets/${encodeURIComponent(p.ticker)}`);
      const m = data.market || data;
      const raw = String(m.result || m.market_result || m.settlement_result || "").toLowerCase();
      if (["yes", "no"].includes(raw)) {
        p.market_result = raw.toUpperCase(); p.status = "resolved";
        p.correct = (p.direction === "UP" && raw === "yes") || (p.direction === "DOWN" && raw === "no");
        p.resolved_at = new Date().toISOString(); saveLedger();
      } else if (["void", "invalid"].includes(raw)) { p.market_result = raw.toUpperCase(); p.status = "void"; p.resolved_at = new Date().toISOString(); saveLedger(); }
    } catch (error) { console.warn("Settlement lookup pending for", p.ticker, error.message); }
  }
}

let marketCache = [];
let marketCacheAt = 0;
let kalshiWs = null;
let kalshiWsStatus = "disabled";
let kalshiWsLastMessageAt = null;
let kalshiWsLastError = null;
let reconnectTimer = null;
let reconnectDelay = 1000;
let subscriptionId = 1;
let subscribedTickers = [];
const sseClients = new Set();

async function getJson(url, timeoutMs = 12000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, {
      signal: controller.signal,
      headers: { accept: "application/json" }
    });
    const body = await response.json().catch(() => ({}));
    if (!response.ok) {
      const message = body && (body.message || body.error) || `Upstream request failed (${response.status})`;
      throw new Error(message);
    }
    return body;
  } finally {
    clearTimeout(timer);
  }
}

function normalizeMarket(m) {
  return {
    ticker: m.ticker,
    title: m.title || m.subtitle || m.ticker,
    subtitle: m.subtitle || "",
    status: m.status || "open",
    yes_bid: m.yes_bid_dollars ?? m.yes_bid,
    yes_ask: m.yes_ask_dollars ?? m.yes_ask,
    no_bid: m.no_bid_dollars ?? m.no_bid,
    no_ask: m.no_ask_dollars ?? m.no_ask,
    last_price: m.last_price_dollars ?? m.last_price,
    volume: m.volume_fp ?? m.volume ?? m.volume_24h_fp ?? m.volume_24h ?? "â",
    open_time: m.open_time || m.open_ts || null,
    close_time: m.close_time || m.close_ts || null,
    event_ticker: m.event_ticker || null,
    series_ticker: m.series_ticker || SERIES,
    result: m.result || m.market_result || m.settlement_result || null
  };
}

function hasKalshiCredentials() {
  return Boolean(process.env.KALSHI_API_KEY_ID && process.env.KALSHI_PRIVATE_KEY);
}

function makeKalshiHeaders() {
  const keyId = process.env.KALSHI_API_KEY_ID;
  let pem = process.env.KALSHI_PRIVATE_KEY;
  if (!keyId || !pem) throw new Error("Kalshi API credentials are not configured");
  pem = pem.replace(/\\n/g, "\n").trim();

  const timestamp = String(Date.now());
  const message = timestamp + "GET" + "/trade-api/ws/v2";
  const signature = crypto.sign(null, Buffer.from(message), pem).toString("base64");

  return {
    "KALSHI-ACCESS-KEY": keyId,
    "KALSHI-ACCESS-TIMESTAMP": timestamp,
    "KALSHI-ACCESS-SIGNATURE": signature
  };
}

function sendSse(event, data) {
  const packet = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const client of sseClients) {
    try { client.write(packet); } catch (_) { sseClients.delete(client); }
  }
}

function publishMarkets() {
  sendSse("markets", {
    markets: marketCache,
    timestamp: Date.now(),
    websocket_status: kalshiWsStatus,
    websocket_last_message_at: kalshiWsLastMessageAt
  });
}

function mergeTicker(msg) {
  const ticker = msg.market_ticker || msg.ticker;
  if (!ticker) return;
  const index = marketCache.findIndex(m => m.ticker === ticker);
  if (index < 0) return;

  const old = marketCache[index];
  const updated = { ...old };

  const mappings = [
    ["yes_bid_dollars", "yes_bid"], ["yes_bid", "yes_bid"],
    ["yes_ask_dollars", "yes_ask"], ["yes_ask", "yes_ask"],
    ["no_bid_dollars", "no_bid"], ["no_bid", "no_bid"],
    ["no_ask_dollars", "no_ask"], ["no_ask", "no_ask"],
    ["price_dollars", "last_price"], ["last_price_dollars", "last_price"],
    ["last_price", "last_price"],
    ["volume_fp", "volume"], ["volume", "volume"]
  ];
  for (const [source, target] of mappings) {
    if (msg[source] !== undefined && msg[source] !== null) updated[target] = msg[source];
  }

  marketCache[index] = updated;
  kalshiWsLastMessageAt = Date.now();
  publishMarkets();
}

async function refreshKalshiMarkets() {
  let markets = [];
  let source = "markets";
  try {
    const data = await getJson(`${KALSHI_BASE}/markets?series_ticker=${SERIES}&status=open&limit=200`);
    markets = Array.isArray(data.markets) ? data.markets : [];
  } catch (firstError) {
    source = "events";
    const data = await getJson(`${KALSHI_BASE}/events?series_ticker=${SERIES}&status=open&with_nested_markets=true&limit=200`);
    const events = Array.isArray(data.events) ? data.events : [];
    markets = events.flatMap(event => (event.markets || []).map(m => ({
      ...m,
      event_ticker: m.event_ticker || event.event_ticker,
      series_ticker: m.series_ticker || event.series_ticker
    })));
    if (!markets.length) throw firstError;
  }

  const normalized = markets
    .filter(m => !m.series_ticker || m.series_ticker === SERIES || String(m.ticker || "").startsWith(`${SERIES}-`))
    .map(normalizeMarket);

  // Preserve the latest streaming quote when REST refreshes metadata.
  const previous = new Map(marketCache.map(m => [m.ticker, m]));
  marketCache = normalized.map(m => {
    const old = previous.get(m.ticker);
    return old ? { ...m,
      yes_bid: old.yes_bid ?? m.yes_bid,
      yes_ask: old.yes_ask ?? m.yes_ask,
      no_bid: old.no_bid ?? m.no_bid,
      no_ask: old.no_ask ?? m.no_ask,
      last_price: old.last_price ?? m.last_price,
      volume: old.volume ?? m.volume
    } : m;
  });
  marketCacheAt = Date.now();
  publishMarkets();
  updateTickerSubscription();
  return { source, count: marketCache.length };
}

function updateTickerSubscription() {
  const ws = kalshiWs;
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  const tickers = marketCache.map(m => m.ticker).filter(Boolean);
  if (!tickers.length) return;

  // A fresh connection gets one filtered ticker subscription.
  if (subscribedTickers.length && tickers.join("|") === subscribedTickers.join("|")) return;

  if (subscribedTickers.length) {
    // The connection supports one ticker subscription. Reconnect to safely
    // replace its market filter when the active contract rolls over.
    ws.close(4000, "Refreshing active market subscription");
    return;
  }

  subscribedTickers = tickers;
  ws.send(JSON.stringify({
    id: subscriptionId++,
    cmd: "subscribe",
    params: { channels: ["ticker"], market_tickers: tickers }
  }));
}

function scheduleReconnect() {
  if (reconnectTimer) return;
  const delay = reconnectDelay;
  reconnectDelay = Math.min(reconnectDelay * 2, 30000);
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    connectKalshiWebSocket();
  }, delay);
}

function connectKalshiWebSocket() {
  if (!hasKalshiCredentials()) {
    kalshiWsStatus = "credentials_missing";
    return;
  }
  if (kalshiWs && (kalshiWs.readyState === WebSocket.OPEN || kalshiWs.readyState === WebSocket.CONNECTING)) return;

  kalshiWsStatus = "connecting";
  sendSse("status", { websocket_status: kalshiWsStatus, timestamp: Date.now() });

  let headers;
  try {
    headers = makeKalshiHeaders();
  } catch (error) {
    kalshiWsStatus = "auth_error";
    kalshiWsLastError = error.message;
    console.error("Kalshi WebSocket auth setup failed:", error.message);
    return;
  }

  const ws = new WebSocket(KALSHI_WS, { headers, handshakeTimeout: 15000 });
  kalshiWs = ws;

  ws.on("open", () => {
    kalshiWsStatus = "connected";
    kalshiWsLastError = null;
    reconnectDelay = 1000;
    subscribedTickers = [];
    console.log("Kalshi WebSocket connected");
    updateTickerSubscription();
    sendSse("status", { websocket_status: kalshiWsStatus, timestamp: Date.now() });
  });

  ws.on("message", raw => {
    kalshiWsLastMessageAt = Date.now();
    let packet;
    try { packet = JSON.parse(raw.toString()); } catch (_) { return; }
    if (packet.type === "ticker" && packet.msg) mergeTicker(packet.msg);
    if (packet.type === "error") {
      kalshiWsLastError = packet.msg?.msg || packet.msg?.code || "Kalshi WebSocket subscription error";
      console.error("Kalshi WebSocket message error:", kalshiWsLastError);
      sendSse("status", { websocket_status: kalshiWsStatus, error: kalshiWsLastError, timestamp: Date.now() });
    }
  });

  ws.on("error", error => {
    kalshiWsLastError = error.message;
    console.error("Kalshi WebSocket error:", error.message);
  });

  ws.on("close", (code, reason) => {
    if (kalshiWs === ws) kalshiWs = null;
    kalshiWsStatus = "disconnected";
    subscribedTickers = [];
    console.log("Kalshi WebSocket closed:", code, reason.toString());
    sendSse("status", { websocket_status: kalshiWsStatus, timestamp: Date.now() });
    scheduleReconnect();
  });
}

app.use(express.json({ limit: "32kb" }));

app.get("/api/health", (_req, res) => {
  res.set("Cache-Control", "no-store");
  res.json({
    ok: true,
    service: "verdant-market-desk",
    timestamp: new Date().toISOString(),
    kalshi_websocket: kalshiWsStatus,
    kalshi_last_message_at: kalshiWsLastMessageAt,
    kalshi_last_error: kalshiWsLastError,
    kalshi_credentials_configured: hasKalshiCredentials()
  });
});

app.get("/api/predictions", (_req, res) => {
  res.set("Cache-Control", "no-store");
  const predictions = predictionLedger.slice().sort((a,b) => new Date(b.recorded_at)-new Date(a.recorded_at));
  res.json({ predictions, summary: predictionSummary(), storage_persistent: ledgerPersistent, timestamp: Date.now() });
});

app.post("/api/predictions", (req, res) => {
  const b = req.body || {};
  const ticker = String(b.ticker || "").trim();
  const direction = String(b.direction || "").toUpperCase();
  if (!ticker.startsWith(`${SERIES}-`) || !["UP", "DOWN", "NEUTRAL"].includes(direction)) return res.status(400).json({ error: "Invalid prediction payload" });
  const existing = predictionLedger.find(p => p.ticker === ticker);
  if (existing) return res.status(200).json({ prediction: existing, duplicate: true });
  const prediction = {
    ticker, title: String(b.title || ticker).slice(0,240), direction,
    up_score: Number.isFinite(Number(b.up_score)) ? Number(b.up_score) : null,
    confidence: Number.isFinite(Number(b.confidence)) ? Math.max(0,Math.min(100,Number(b.confidence))) : null,
    score: Number.isFinite(Number(b.score)) ? Number(b.score) : null,
    btc_price: Number.isFinite(Number(b.btc_price)) ? Number(b.btc_price) : null,
    model_version: String(b.model_version || "VERDANT-EARLY-2").slice(0,80),
    open_time: b.open_time || null, close_time: b.close_time || null,
    recorded_at: new Date().toISOString(), status: direction === "NEUTRAL" ? "no_call" : "pending", market_result: null, correct: null
  };
  predictionLedger.push(prediction); saveLedger();
  res.status(201).json({ prediction, storage_persistent: ledgerPersistent });
});

app.get("/api/btc/price", async (_req, res) => {
  try {
    const data = await getJson(`${BINANCE_BASE}/ticker/price?symbol=BTCUSDT`);
    res.set("Cache-Control", "no-store");
    res.json({ symbol: "BTCUSDT", price: Number(data.price), timestamp: Date.now() });
  } catch (error) {
    res.status(502).json({ error: "BTC price feed unavailable", detail: error.message });
  }
});

app.get("/api/btc/klines", async (req, res) => {
  try {
    const requested = Number(req.query.limit || 500);
    const limit = Math.max(100, Math.min(1000, Number.isFinite(requested) ? requested : 500));
    const data = await getJson(`${BINANCE_BASE}/klines?symbol=BTCUSDT&interval=1m&limit=${limit}`);
    res.set("Cache-Control", "no-store");
    res.json({ symbol: "BTCUSDT", interval: "1m", limit, candles: data, timestamp: Date.now() });
  } catch (error) {
    res.status(502).json({ error: "BTC candle feed unavailable", detail: error.message });
  }
});

app.get("/api/kalshi/markets", async (_req, res) => {
  try {
    if (!marketCache.length || Date.now() - marketCacheAt > 30000) {
      await refreshKalshiMarkets();
    }
    res.set("Cache-Control", "no-store");
    res.json({
      markets: marketCache,
      count: marketCache.length,
      series_ticker: SERIES,
      source: "rest_cache_plus_websocket",
      websocket_status: kalshiWsStatus,
      websocket_last_message_at: kalshiWsLastMessageAt,
      timestamp: Date.now()
    });
  } catch (error) {
    res.status(502).json({ error: "Kalshi market feed unavailable", detail: error.message });
  }
});

app.get("/api/kalshi/stream", (req, res) => {
  res.set({
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache, no-transform",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no"
  });
  res.flushHeaders();
  res.write(`event: status\ndata: ${JSON.stringify({
    websocket_status: kalshiWsStatus,
    timestamp: Date.now()
  })}\n\n`);
  if (marketCache.length) {
    res.write(`event: markets\ndata: ${JSON.stringify({
      markets: marketCache,
      timestamp: Date.now(),
      websocket_status: kalshiWsStatus
    })}\n\n`);
  }
  sseClients.add(res);
  req.on("close", () => sseClients.delete(res));
});

app.get("/api/kalshi/market/:ticker", async (req, res) => {
  try {
    const ticker = encodeURIComponent(req.params.ticker);
    const data = await getJson(`${KALSHI_BASE}/markets/${ticker}`);
    res.set("Cache-Control", "no-store");
    res.json({ market: normalizeMarket(data.market || data) });
  } catch (error) {
    res.status(502).json({ error: "Kalshi market lookup unavailable", detail: error.message });
  }
});

app.use(express.static(path.join(__dirname, "public")));
app.get("*", (_req, res) => res.sendFile(path.join(__dirname, "public", "index.html")));

loadLedger();

const server = app.listen(PORT, "0.0.0.0", () => {
  console.log(`VERDANT server listening on ${PORT}`);
  setInterval(() => resolvePredictions().catch(error => console.error("Prediction settlement check failed:", error.message)), 45000);
  resolvePredictions().catch(() => {});
  if (hasKalshiCredentials()) {
    connectKalshiWebSocket();
    refreshKalshiMarkets().catch(error => console.error("Initial Kalshi REST refresh failed:", error.message));
    setInterval(() => {
      refreshKalshiMarkets().catch(error => console.error("Kalshi market refresh failed:", error.message));
    }, 30000);
  } else {
    kalshiWsStatus = "credentials_missing";
    console.log("Kalshi WebSocket disabled: credentials are not configured.");
    refreshKalshiMarkets().catch(error => console.error("Initial Kalshi REST refresh failed:", error.message));
    setInterval(() => {
      refreshKalshiMarkets().catch(error => console.error("Kalshi market refresh failed:", error.message));
    }, 30000);
  }
});

// Keep SSE connections alive through idle periods and proxies.
setInterval(() => {
  for (const client of sseClients) {
    try { client.write(": keep-alive\n\n"); } catch (_) { sseClients.delete(client); }
  }
}, 20000);

process.on("SIGTERM", () => {
  if (reconnectTimer) clearTimeout(reconnectTimer);
  if (kalshiWs) kalshiWs.close();
  server.close(() => process.exit(0));
});
