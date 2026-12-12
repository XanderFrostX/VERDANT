
const express = require("express");
const path = require("path");

const app = express();
const PORT = process.env.PORT || 3000;
const BASE = "https://external-api.kalshi.com/trade-api/v2";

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
      series_ticker: "KXBTC15M",
      status: "open",
      limit: "1000"
    });

    const data = await get("/markets?" + params.toString());

    const markets = Array.isArray(data.markets)
      ? data.markets
      : [];

    res.json({
      source: "Kalshi KXBTC15M",
      count: markets.length,
      markets: markets.map(m => ({
        ticker: m.ticker,
        title: m.title,
        subtitle: m.subtitle,
        status: m.status,
        yes_bid: m.yes_bid_dollars,
        yes_ask: m.yes_ask_dollars,
        no_bid: m.no_bid_dollars,
        no_ask: m.no_ask_dollars,
        last_price: m.last_price_dollars,
        volume: m.volume_fp,
        open_time: m.open_time,
        close_time: m.close_time,
        event_ticker: m.event_ticker,
        series_ticker: m.series_ticker
      }))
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

app.get("*", (_req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

app.listen(PORT, "0.0.0.0", () => {
  console.log("VERDANT running on port " + PORT);
});
