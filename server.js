
const express = require("express");
const path = require("path");

const app = express();
const PORT = process.env.PORT || 3000;
const BASE = "https://external-api.kalshi.com/trade-api/v2";
const SERIES = "KXBTC15M";

app.use(express.static(path.join(__dirname, "public")));

async function get(endpoint) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);

  try {
    const response = await fetch(BASE + endpoint, {
      signal: controller.signal,
      headers: { Accept: "application/json" }
    });

    if (!response.ok) {
      throw new Error("Kalshi HTTP " + response.status);
    }

    return await response.json();
  } finally {
    clearTimeout(timeout);
  }
}

app.get("/api/health", (_req, res) => {
  res.json({
    status: "ok",
    service: "VERDANT read-only"
  });
});

app.get("/api/kalshi/markets", async (_req, res) => {
  try {
    const params = new URLSearchParams({
      series_ticker: SERIES,
      status: "open",
      with_nested_markets: "true",
      limit: "200"
    });

    const data = await get("/events?" + params.toString());

    const events = Array.isArray(data.events)
      ? data.events
      : [];

    const markets = [];

    for (const event of events) {
      if (event.series_ticker !== SERIES) continue;

      const nested = Array.isArray(event.markets)
        ? event.markets
        : [];

      for (const market of nested) {
        if (
          market.ticker &&
          market.ticker.startsWith(SERIES + "-")
        ) {
          markets.push({
            ticker: market.ticker,
            title: market.title || event.title,
            subtitle: market.subtitle || event.sub_title,
            status: market.status,
            yes_bid: market.yes_bid_dollars,
            yes_ask: market.yes_ask_dollars,
            no_bid: market.no_bid_dollars,
            no_ask: market.no_ask_dollars,
            last_price: market.last_price_dollars,
            volume: market.volume_fp,
            open_time: market.open_time,
            close_time: market.close_time,
            event_ticker: event.event_ticker,
            series_ticker: event.series_ticker
          });
        }
      }
    }

    res.json({
      source: "Kalshi BTC 15-minute series",
      series: SERIES,
      events_found: events.length,
      count: markets.length,
      markets
    });

  } catch (error) {
    console.error("Kalshi error:", error.message);

    res.status(502).json({
      error: "Could not retrieve Bitcoin markets",
      detail: error.message
    });
  }
});

app.get("/api/kalshi/market/:ticker", async (req, res) => {
  const ticker = req.params.ticker;

  if (!/^[A-Za-z0-9_-]+$/.test(ticker)) {
    return res.status(400).json({
      error: "Invalid ticker"
    });
  }

  try {
    const data = await get(
      "/markets/" + encodeURIComponent(ticker)
    );
    res.json(data);
  } catch (error) {
    res.status(502).json({
      error: "Could not retrieve market",
      detail: error.message
    });
  }
});

app.get("/api/btc/price", async (req, res) => {
  try {
    const response = await fetch(
      "https://data-api.binance.vision/api/v3/ticker/price?symbol=BTCUSDT"
    );

    if (!response.ok) {
      throw new Error("Binance HTTP " + response.status);
    }

    const data = await response.json();

    res.json({
      symbol: "BTCUSDT",
      price: Number(data.price),
      updated_at: new Date().toISOString()
    });
  } catch (error) {
    res.status(502).json({
      error: "Could not retrieve BTC price",
      detail: error.message
    });
  }
});

app.get("*", (_req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

app.listen(PORT, "0.0.0.0", () => {
  console.log("VERDANT running on port " + PORT);
});
