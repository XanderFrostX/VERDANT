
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
  res.json({ status: "ok", service: "VERDANT read-only" });
});

app.get("/api/kalshi/markets", async (_req, res) => {
  try {
    let cursor = "";
    const found = new Map();
    let pages = 0;

    for (let i = 0; i < 10; i++) {
      const params = new URLSearchParams({
        status: "open",
        limit: "1000"
      });

      if (cursor) params.set("cursor", cursor);

      const data = await get("/markets?" + params.toString());
      pages++;

      const markets = Array.isArray(data.markets)
        ? data.markets
        : [];

      for (const market of markets) {
        const searchable = [
          market.ticker,
          market.title,
          market.subtitle,
          market.event_ticker,
          market.series_ticker
        ].filter(Boolean).join(" ").toLowerCase();

        if (
          searchable.includes("bitcoin") ||
          searchable.includes("btc")
        ) {
          found.set(market.ticker, market);
        }
      }

      cursor = data.cursor || "";

      if (!cursor || markets.length === 0) break;
    }

    const markets = [...found.values()];

    res.json({
      source: "Kalshi public market data",
      count: markets.length,
      pages_scanned: pages,
      markets
    });

  } catch (error) {
    console.error("Kalshi error:", error.message);

    res.status(502).json({
      error: "Could not retrieve Kalshi markets",
      detail: error.message
    });
  }
});

app.get("/api/kalshi/market/:ticker", async (req, res) => {
  const ticker = req.params.ticker;

  if (!/^[A-Za-z0-9_-]+$/.test(ticker)) {
    return res.status(400).json({ error: "Invalid ticker" });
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
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

app.listen(PORT, "0.0.0.0", () => {
  console.log("VERDANT running on port " + PORT);
});
