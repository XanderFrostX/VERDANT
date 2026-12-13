
"use strict";

const express = require("express");
const path = require("path");

const app = express();
const PORT = Number(process.env.PORT) || 3000;

const KALSHI_BASE =
  "https://external-api.kalshi.com/trade-api/v2";

const BINANCE_BASE =
  "https://data-api.binance.vision/api/v3";

const SERIES = "KXBTC15M";
const REQUEST_TIMEOUT = 12000;

app.disable("x-powered-by");
app.use(express.json({ limit: "20kb" }));

// --------------------------------------------------
// Shared HTTP helper
// --------------------------------------------------

async function getJson(url) {
  const controller = new AbortController();

  const timeout = setTimeout(() => {
    controller.abort();
  }, REQUEST_TIMEOUT);

  try {
    const response = await fetch(url, {
      method: "GET",
      headers: {
        Accept: "application/json"
      },
      signal: controller.signal
    });

    if (!response.ok) {
      throw new Error(
        "Upstream HTTP " + response.status
      );
    }

    return await response.json();

  } finally {
    clearTimeout(timeout);
  }
}

function sendError(res, error, label) {
  console.error(label + ":", error.message);

  res.set("Cache-Control", "no-store");

  res.status(502).json({
    error: label,
    detail: error.message
  });
}

// --------------------------------------------------
// Health check
// --------------------------------------------------

app.get("/api/health", (req, res) => {
  res.set("Cache-Control", "no-store");

  res.json({
    status: "ok",
    service: "VERDANT read-only",
    series: SERIES,
    timestamp: new Date().toISOString()
  });
});

// --------------------------------------------------
// BTC spot price
// --------------------------------------------------

app.get("/api/btc/price", async (req, res) => {
  try {
    const data = await getJson(
      BINANCE_BASE + "/ticker/price?symbol=BTCUSDT"
    );

    const price = Number(data.price);

    if (!Number.isFinite(price)) {
      throw new Error("Invalid BTC price returned");
    }

    res.set("Cache-Control", "no-store");

    res.json({
      symbol: "BTCUSDT",
      price,
      timestamp: new Date().toISOString()
    });

  } catch (error) {
    sendError(res, error, "BTC price unavailable");
  }
});

// --------------------------------------------------
// BTC one-minute candles
// Used by the VERDANT momentum analyst
// --------------------------------------------------

app.get("/api/btc/klines", async (req, res) => {
  try {
    const url =
      BINANCE_BASE +
      "/klines?symbol=BTCUSDT&interval=1m&limit=20";

    const candles = await getJson(url);

    if (!Array.isArray(candles)) {
      throw new Error("Invalid candle data returned");
    }

    res.set("Cache-Control", "no-store");

    res.json({
      symbol: "BTCUSDT",
      interval: "1m",
      candles,
      timestamp: new Date().toISOString()
    });

  } catch (error) {
    sendError(res, error, "BTC candle history unavailable");
  }
});

// --------------------------------------------------
// Kalshi BTC 15-minute market discovery
// --------------------------------------------------

app.get("/api/kalshi/markets", async (req, res) => {
  try {
    const params = new URLSearchParams({
      series_ticker: SERIES,
      status: "open",
      with_nested_markets: "true",
      limit: "200"
    });

    const data = await getJson(
      KALSHI_BASE + "/events?" + params.toString()
    );

    const events = Array.isArray(data.events)
      ? data.events
      : [];

    const markets = [];

    for (const event of events) {
      const nestedMarkets = Array.isArray(event.markets)
        ? event.markets
        : [];

      for (const market of nestedMarkets) {
        if (
          !market.ticker ||
          !market.ticker.startsWith(SERIES + "-")
        ) {
          continue;
        }

        markets.push({
          ticker: market.ticker,

          title:
            market.title ||
            event.title ||
            "Bitcoin market",

          subtitle: market.subtitle || "",

          status: market.status || "open",

          yes_bid:
            market.yes_bid_dollars ??
            market.yes_bid ??
            null,

          yes_ask:
            market.yes_ask_dollars ??
            market.yes_ask ??
            null,

          no_bid:
            market.no_bid_dollars ??
            market.no_bid ??
            null,

          no_ask:
            market.no_ask_dollars ??
            market.no_ask ??
            null,

          last_price:
            market.last_price_dollars ??
            market.last_price ??
            null,

          volume:
            market.volume_fp ??
            market.volume ??
            null,

          open_time: market.open_time || null,
          close_time: market.close_time || null,

          event_ticker:
            market.event_ticker ||
            event.event_ticker ||
            null,

          series_ticker:
            market.series_ticker ||
            event.series_ticker ||
            SERIES
        });
      }
    }

    // Newest closing markets first.
    markets.sort((a, b) => {
      return new Date(a.close_time || 0) -
        new Date(b.close_time || 0);
    });

    res.set("Cache-Control", "no-store");

    res.json({
      source: "Kalshi public market data",
      series: SERIES,
      events_found: events.length,
      count: markets.length,
      markets,
      timestamp: new Date().toISOString()
    });

  } catch (error) {
    sendError(res, error, "Kalshi market request failed");
  }
});

// --------------------------------------------------
// Individual Kalshi market lookup
// --------------------------------------------------

app.get("/api/kalshi/market/:ticker", async (req, res) => {
  const ticker = req.params.ticker;

  if (!/^[A-Za-z0-9_-]+$/.test(ticker)) {
    return res.status(400).json({
      error: "Invalid market ticker"
    });
  }

  try {
    const data = await getJson(
      KALSHI_BASE +
      "/markets/" +
      encodeURIComponent(ticker)
    );

    res.set("Cache-Control", "no-store");
    res.json(data);

  } catch (error) {
    sendError(res, error, "Kalshi market lookup failed");
  }
});

// --------------------------------------------------
// Serve VERDANT website
// --------------------------------------------------

app.use(express.static(
  path.join(__dirname, "public"),
  {
    index: "index.html",
    maxAge: 0
  }
));

// Website fallback
app.use((req, res) => {
  if (req.method !== "GET") {
    return res.status(404).json({
      error: "Route not found"
    });
  }

  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

// --------------------------------------------------
// Start server
// --------------------------------------------------

app.listen(PORT, "0.0.0.0", () => {
  console.log("----------------------------------");
  console.log("VERDANT Market Desk is running");
  console.log("Port:", PORT);
  console.log("Kalshi series:", SERIES);
  console.log("Mode: PUBLIC READ-ONLY");
  console.log("----------------------------------");
});
