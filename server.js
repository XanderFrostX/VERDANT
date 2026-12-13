const express = require("express");
const path = require("path");

const app = express();
const PORT = process.env.PORT || 3000;
const KALSHI_BASE = "https://external-api.kalshi.com/trade-api/v2";
const BINANCE_BASE = "https://data-api.binance.vision/api/v3";
const SERIES = "KXBTC15M";

async function getJson(url, timeoutMs = 12000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, {
      signal: controller.signal,
      headers: { "accept": "application/json" }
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
    volume: m.volume ?? m.volume_24h ?? "â",
    open_time: m.open_time || m.open_ts || null,
    close_time: m.close_time || m.close_ts || null,
    event_ticker: m.event_ticker || null,
    series_ticker: m.series_ticker || SERIES
  };
}

app.get("/api/health", (_req, res) => {
  res.json({ ok: true, service: "verdant-market-desk", timestamp: new Date().toISOString() });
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
    // 500 one-minute candles provide roughly 8 hours of history.
    const requested = Number(req.query.limit || 500);
    const limit = Math.max(100, Math.min(1000, Number.isFinite(requested) ? requested : 500));
    const data = await getJson(`${BINANCE_BASE}/klines?symbol=BTCUSDT&interval=1m&limit=${limit}`);
    res.set("Cache-Control", "no-store");
    res.json({
      symbol: "BTCUSDT",
      interval: "1m",
      limit,
      candles: data,
      timestamp: Date.now()
    });
  } catch (error) {
    res.status(502).json({ error: "BTC candle feed unavailable", detail: error.message });
  }
});

app.get("/api/kalshi/markets", async (_req, res) => {
  try {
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
    res.set("Cache-Control", "no-store");
    res.json({ markets: normalized, count: normalized.length, series_ticker: SERIES, source, timestamp: Date.now() });
  } catch (error) {
    res.status(502).json({ error: "Kalshi market feed unavailable", detail: error.message });
  }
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

app.listen(PORT, "0.0.0.0", () => {
  console.log(`VERDANT server listening on ${PORT}`);
});
