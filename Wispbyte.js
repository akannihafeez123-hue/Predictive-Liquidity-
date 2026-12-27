#!/usr/bin/env node
'use strict';

/**
 * OPPOSITION-TRAP ENGINE — built from Opposite setup -Upgrade-Main.js
 *
 * Trade thesis:
 * 1) Detect a primary-side directional push/lure from CLOSED 15M OHLCV candles.
 * 2) Detect that the primary side is trapped, manipulated-like, rejected, or
 *    has failed to continue. The trade direction is the OPPOSITE side.
 * 3) Require 4H AND 1H structural order-flow analysis to agree with that
 *    opposite direction.
 * 4) Require CLOSED 15M AND 5M momentum to confirm the same opposite direction.
 * 5) Require a 15M sweep/reclaim, live order-book imbalance, public executed-
 *    trade delta, and a completed 1H direction candle with volume confirmation.
 * 6) Select a 50/75/100% allocation tier against configured base risk.
 * 7) Enter at the latest completed 5M close after all confirmations; no extra
 *    retest is required after the reclaim and confirmations.
 *
 * Data honesty: 4H/1H structural order-flow is an OHLCV-derived pressure and
 * swing proxy. Separate live public fills provide executed-trade delta and the
 * public depth endpoint provides order-book imbalance. Neither proves spoofing
 * intent or reveals all hidden liquidity.

 */

const https = require('https');
const http = require('http');
const fs = require('fs');
const path = require('path');
try { require('dotenv').config(); } catch (_) { /* hosting environment variables are also supported */ }

const CFG = {
  baseUrl: (process.env.BITGET_BASE_URL || 'https://api.bitget.com').replace(/\/+$/, ''),
  productType: process.env.BITGET_PRODUCT_TYPE || 'USDT-FUTURES',
  quote: process.env.QUOTE_ASSET || 'USDT',
  scanIntervalMs: Math.max(90_000, Number(process.env.SCAN_INTERVAL_MS || 90_000)),
  cycleBatchSize: Math.max(1, Math.min(50, Number(process.env.BATCH_SIZE || 50))),
  scanConcurrency: Math.max(1, Math.min(10, Number(process.env.SCAN_CONCURRENCY || 5))),
  cyclePauseMs: Math.max(100, Number(process.env.BATCH_PAUSE_MS || 700)),
  maxSymbols: Math.max(0, Number(process.env.MAX_SYMBOLS || 0)), // 0 = full universe
  minQuoteVolume: Math.max(0, Number(process.env.MIN_24H_QUOTE_VOLUME || 0)),
  cooldownMs: Math.max(60_000, Number(process.env.ALERT_COOLDOWN_MINUTES || 180) * 60_000),
  telegramToken: String(process.env.TELEGRAM_TOKEN || process.env.TELEGRAM_BOT_TOKEN || process.env.BOT_TOKEN || '').trim(),
  telegramChatId: String(process.env.TELEGRAM_CHAT_ID || process.env.TELEGRAM_TARGET_CHAT_ID || process.env.CHAT_ID || '').trim(),
  telegramPolling: String(process.env.TELEGRAM_COMMAND_POLLING || 'true').toLowerCase() !== 'false',
  telegramScanIssueReports: String(process.env.TELEGRAM_SCAN_ISSUE_REPORTS || 'false').toLowerCase() === 'true',
  port: Number(process.env.PORT || 10000),
  host: process.env.HOST || '0.0.0.0',
  candles: 120,
  orderBookDepth: Math.max(5, Math.min(100, Number(process.env.ORDERBOOK_DEPTH || 50))),
  orderBookBuyThreshold: Number(process.env.ORDERBOOK_BUY_IMBALANCE || 0.56),
  orderBookSellThreshold: Number(process.env.ORDERBOOK_SELL_IMBALANCE || 0.44),
  tapeDeltaThreshold: Number(process.env.TRADE_TAPE_DELTA_THRESHOLD || 0.08),
  tapeMaxAgeMs: Math.max(30_000, Number(process.env.TRADE_TAPE_MAX_AGE_MS || 120_000)),
  bookMaxAgeMs: Math.max(5_000, Number(process.env.ORDERBOOK_MAX_AGE_MS || 20_000)),
  sweepLookback: Math.max(8, Number(process.env.SWEEP_LOOKBACK || 20)),
  sweepMinWickAtr: Number(process.env.SWEEP_MIN_WICK_ATR || 0.08),
  positionTier50: Number(process.env.POSITION_TIER_50_SCORE || 72),
  positionTier75: Number(process.env.POSITION_TIER_75_SCORE || 82),
  positionTier100: Number(process.env.POSITION_TIER_100_SCORE || 90),
  timeframes: { h4: '4H', h1: '1H', m15: '15m', m5: '5m' },
};

const sleep = ms => new Promise(r => setTimeout(r, ms));
const num = (v, d = 0) => Number.isFinite(Number(v)) ? Number(v) : d;
const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
const fmt = (v, p = 6) => Number(v).toLocaleString('en-US', { maximumFractionDigits: p });
const cooldowns = new Map();
const seenAlerts = new Map();
const ALERT_LEDGER_PATH = process.env.ALERT_LEDGER_PATH || path.join(process.env.DATA_DIR || process.cwd(), 'opposition-trap-alert-ledger.json');
const NEON_ALERT_TABLE = 'opposition_trap_alerts';
let neonSql = null;
let neonLedgerReady = false;
const ALERT_LEDGER_MAX = 50000;
let localLedgerDirty = false;
function loadAlertLedger() {
  try {
    const parsed = JSON.parse(fs.readFileSync(ALERT_LEDGER_PATH, 'utf8'));
    if (Array.isArray(parsed)) {
      for (const row of parsed.slice(-ALERT_LEDGER_MAX)) {
        if (row && row.key && row.sentAt) seenAlerts.set(String(row.key), Number(row.sentAt));
      }
    }
  } catch (_) {}
}
function persistLocalAlertLedger() {
  if (!localLedgerDirty) return;
  const rows = [...seenAlerts.entries()].slice(-ALERT_LEDGER_MAX).map(([key, sentAt]) => ({ key, sentAt }));
  try {
    const tmp = `${ALERT_LEDGER_PATH}.tmp-${process.pid}`;
    fs.mkdirSync(path.dirname(ALERT_LEDGER_PATH), { recursive: true });
    fs.writeFileSync(tmp, JSON.stringify(rows), { mode: 0o600 });
    fs.renameSync(tmp, ALERT_LEDGER_PATH);
    localLedgerDirty = false;
  } catch (e) {
    console.warn('[LEDGER] Could not persist local alert ledger:', e.message);
  }
}
async function saveAlertLedgerEntry(key, sentAt) {
  // One small upsert per successfully delivered alert. Never rewrite a growing
  // 50,000-entry JSONB blob for every signal.
  if (neonSql && neonLedgerReady) {
    try {
      await neonSql`
        INSERT INTO opposition_trap_alerts (alert_key, sent_at)
        VALUES (${key}, ${sentAt})
        ON CONFLICT (alert_key) DO UPDATE SET sent_at = GREATEST(opposition_trap_alerts.sent_at, EXCLUDED.sent_at)
      `;
      return;
    } catch (e) {
      console.error('[NEON] Alert-ledger row write failed; falling back to local persistence:', e.message);
      localLedgerDirty = true;
      persistLocalAlertLedger();
      return;
    }
  }
  localLedgerDirty = true;
  persistLocalAlertLedger();
}

loadAlertLedger();

async function initNeonLedger() {
  const databaseUrl = String(process.env.DATABASE_URL || '').trim();
  if (!databaseUrl) {
    console.log('[LEDGER] DATABASE_URL not configured; using local alert ledger.');
    return false;
  }
  try {
    const postgres = require('postgres');
    neonSql = postgres(databaseUrl, {
      ssl: 'require', max: 1, idle_timeout: 20, connect_timeout: 10,
      prepare: false, onnotice: () => {},
    });
    await neonSql`CREATE TABLE IF NOT EXISTS opposition_trap_alerts (
      alert_key TEXT PRIMARY KEY,
      sent_at BIGINT NOT NULL
    )`;
    await neonSql`CREATE INDEX IF NOT EXISTS opposition_trap_alerts_sent_at_idx ON opposition_trap_alerts (sent_at DESC)`;

    // Import the previous JSONB ledger once, if an earlier build created it.
    // The migration is best-effort and never blocks the scanner if that legacy
    // table/key is absent.
    try {
      await neonSql`
        INSERT INTO opposition_trap_alerts (alert_key, sent_at)
        SELECT item->>'key', (item->>'sentAt')::bigint
        FROM state_store s
        CROSS JOIN LATERAL jsonb_array_elements(s.payload) AS item
        WHERE s.key = 'opposition_trap_alert_ledger.json'
          AND jsonb_typeof(s.payload) = 'array'
          AND item ? 'key' AND item ? 'sentAt'
        ON CONFLICT (alert_key) DO NOTHING
      `;
    } catch (_) { /* no legacy state_store table is a normal first-install case */ }

    const rows = await neonSql`
      SELECT alert_key, sent_at FROM opposition_trap_alerts
      ORDER BY sent_at DESC LIMIT ${ALERT_LEDGER_MAX}
    `;
    for (const row of rows || []) {
      const key = String(row.alert_key || ''), sentAt = Number(row.sent_at);
      if (key && Number.isFinite(sentAt) && (!seenAlerts.has(key) || seenAlerts.get(key) < sentAt)) seenAlerts.set(key, sentAt);
    }
    neonLedgerReady = true;
    console.log(`[NEON] Compact alert ledger ready; restored ${seenAlerts.size} unique alert key(s).`);
    return true;
  } catch (e) {
    neonSql = null;
    neonLedgerReady = false;
    console.error('[NEON] Alert-ledger initialization failed; local ledger remains active:', e.message);
    return false;
  }
}

let scanBusy = false;
let lastScan = { at: null, symbols: 0, checked: 0, alerts: 0, errors: 0, status: 'BOOTING' };
let universeCache = { at: 0, rows: [] };
let telegramOffset = 0;
let telegramBootDelivered = false;
let telegramPollBusy = false;

function request(url, timeoutMs = 15000) {
  return new Promise((resolve, reject) => {
    const lib = url.startsWith('https:') ? https : http;
    const req = lib.get(url, { timeout: timeoutMs, headers: { 'User-Agent': 'Deepscan-Two-Sword/1.0' } }, res => {
      let data = '';
      res.setEncoding('utf8');
      res.on('data', c => data += c);
      res.on('end', () => {
        try {
          const parsed = JSON.parse(data);
          if (res.statusCode < 200 || res.statusCode >= 300) return reject(new Error(`HTTP ${res.statusCode}: ${data.slice(0, 180)}`));
          resolve(parsed);
        } catch (e) { reject(new Error(`Invalid response (${res.statusCode}): ${data.slice(0, 180)}`)); }
      });
    });
    req.on('timeout', () => req.destroy(new Error('Request timeout')));
    req.on('error', reject);
  });
}

async function bitget(path) {
  let lastError;
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      const data = await request(`${CFG.baseUrl}${path}`, 20000);
      if (data.code && data.code !== '00000') throw new Error(`Bitget ${data.code}: ${data.msg || 'API error'}`);
      return data.data;
    } catch (e) {
      lastError = e;
      if (attempt < 2) await sleep(350 * attempt);
    }
  }
  throw lastError;
}

async function getUniverse(force = false) {
  if (!force && Date.now() - universeCache.at < 5 * 60_000 && universeCache.rows.length) return universeCache.rows;
  const [contracts, tickers] = await Promise.all([
    bitget(`/api/v2/mix/market/contracts?productType=${encodeURIComponent(CFG.productType)}`),
    bitget(`/api/v2/mix/market/tickers?productType=${encodeURIComponent(CFG.productType)}`).catch(() => []),
  ]);
  const tickerMap = new Map((Array.isArray(tickers) ? tickers : []).map(t => [String(t.symbol), t]));
  let rows = (Array.isArray(contracts) ? contracts : [])
    .filter(c => String(c.quoteCoin || '').toUpperCase() === CFG.quote &&
      String(c.symbol || '').toUpperCase().endsWith(CFG.quote) &&
      (!c.symbolStatus || String(c.symbolStatus).toLowerCase() === 'normal'))
    .map(c => {
      const t = tickerMap.get(c.symbol) || {};
      return { symbol: c.symbol, quoteVolume: num(t.usdtVolume || t.quoteVolume || t.turnover24h) };
    })
    .filter(x => x.symbol);
  if (CFG.minQuoteVolume > 0) rows = rows.filter(x => x.quoteVolume >= CFG.minQuoteVolume);
  rows.sort((a, b) => b.quoteVolume - a.quoteVolume);
  if (CFG.maxSymbols > 0) rows = rows.slice(0, CFG.maxSymbols);
  universeCache = { at: Date.now(), rows };
  console.log(`[UNIVERSE] ${rows.length} ${CFG.quote} perpetual symbols`);
  return rows;
}

async function getCandles(symbol, granularity) {
  const query = `/api/v2/mix/market/candles?symbol=${encodeURIComponent(symbol)}&productType=${encodeURIComponent(CFG.productType)}&granularity=${encodeURIComponent(granularity)}&limit=${CFG.candles}`;
  const normalize = rows => (Array.isArray(rows) ? rows : []).map(r => ({
    time: num(r[0]), open: num(r[1]), high: num(r[2]), low: num(r[3]),
    close: num(r[4]), volume: num(r[5]), quoteVolume: num(r[6]),
  })).filter(c => c.time > 0 && c.open > 0 && c.high >= c.low && c.close > 0)
    .sort((a, b) => a.time - b.time);

  // Match the main system's public-market-data fallback approach: Bitget first,
  // then Bybit, then Binance. All sources are normalized to oldest -> newest.
  try {
    const rows = await bitget(query);
    const candles = normalize(rows);
    if (candles.length >= 20) return candles;
    throw new Error(`Bitget returned only ${candles.length} valid candles`);
  } catch (bitgetError) {
    console.warn(`[DATA] Bitget ${symbol} ${granularity} failed: ${bitgetError.message}; trying Bybit.`);
  }

  const bybitTf = { '4H': '240', '1H': '60', '15m': '15', '5m': '5' }[granularity];
  if (bybitTf) {
    try {
      const resp = await request(
        `https://api.bybit.com/v5/market/kline?category=linear&symbol=${encodeURIComponent(symbol)}&interval=${bybitTf}&limit=${CFG.candles}`,
        15000
      );
      const list = resp?.result?.list;
      if (resp?.retCode === 0 && Array.isArray(list)) {
        const candles = normalize(list.slice().reverse().map(r => [r[0], r[1], r[2], r[3], r[4], r[5], r[6]]));
        if (candles.length >= 20) {
          console.log(`[DATA] Bybit fallback ${symbol} ${granularity}: ${candles.length} candles`);
          return candles;
        }
      }
    } catch (e) { console.warn(`[DATA] Bybit ${symbol} ${granularity} failed: ${e.message}`); }
  }

  const binanceTf = { '4H': '4h', '1H': '1h', '15m': '15m', '5m': '5m' }[granularity];
  if (binanceTf) {
    try {
      const resp = await request(
        `https://api.binance.com/api/v3/klines?symbol=${encodeURIComponent(symbol)}&interval=${binanceTf}&limit=${CFG.candles}`,
        15000
      );
      if (Array.isArray(resp)) {
        const candles = normalize(resp);
        if (candles.length >= 20) {
          console.log(`[DATA] Binance fallback ${symbol} ${granularity}: ${candles.length} candles`);
          return candles;
        }
      }
    } catch (e) { console.warn(`[DATA] Binance ${symbol} ${granularity} failed: ${e.message}`); }
  }
  throw new Error(`${symbol} ${granularity}: no exchange returned at least 20 valid candles`);
}


// Live public market microstructure: order-book depth and executed public fills.
// Bitget V3 public endpoints are preferred; Bybit public endpoints are fallback.
async function getOrderBook(symbol) {
  try {
    const resp = await request(`${CFG.baseUrl}/api/v3/market/orderbook?category=${encodeURIComponent(CFG.productType)}&symbol=${encodeURIComponent(symbol)}&limit=${CFG.orderBookDepth}`, 12000);
    const d = resp?.data;
    if (resp?.code === '00000' && d && Array.isArray(d.b) && Array.isArray(d.a)) {
      return normalizeOrderBook(d.b, d.a, num(d.ts, Date.now()), 'Bitget');
    }
    throw new Error(resp?.msg || 'unexpected Bitget order-book response');
  } catch (e) {
    console.warn(`[MICRO] Bitget order book ${symbol} failed: ${e.message}; trying Bybit.`);
  }
  const resp = await request(`https://api.bybit.com/v5/market/orderbook?category=linear&symbol=${encodeURIComponent(symbol)}&limit=${CFG.orderBookDepth}`, 12000);
  const d = resp?.result;
  if (resp?.retCode !== 0 || !d || !Array.isArray(d.b) || !Array.isArray(d.a)) throw new Error(`No live order book available (${symbol})`);
  return normalizeOrderBook(d.b, d.a, num(resp.time, Date.now()), 'Bybit');
}
function normalizeOrderBook(bids, asks, timestamp, source) {
  const bidRows = bids.map(x => ({ price: num(x[0]), size: num(x[1]) })).filter(x => x.price > 0 && x.size > 0);
  const askRows = asks.map(x => ({ price: num(x[0]), size: num(x[1]) })).filter(x => x.price > 0 && x.size > 0);
  const bidNotional = bidRows.reduce((a, x) => a + x.price * x.size, 0);
  const askNotional = askRows.reduce((a, x) => a + x.price * x.size, 0);
  const total = bidNotional + askNotional;
  if (!bidRows.length || !askRows.length || !total) throw new Error('Empty/invalid order-book depth');
  return { bidNotional, askNotional, imbalance: bidNotional / total, spreadPct: ((askRows[0].price - bidRows[0].price) / ((askRows[0].price + bidRows[0].price) / 2)) * 100,
    timestamp, ageMs: Math.max(0, Date.now() - timestamp), source, bidLevels: bidRows.length, askLevels: askRows.length };
}
async function getExecutedTradeFlow(symbol) {
  try {
    const resp = await request(`${CFG.baseUrl}/api/v3/market/fills?category=${encodeURIComponent(CFG.productType)}&symbol=${encodeURIComponent(symbol)}&limit=100`, 12000);
    if (resp?.code === '00000' && Array.isArray(resp.data)) return normalizeTradeFlow(resp.data, 'Bitget', x => ({ side: String(x.side || '').toLowerCase(), price: num(x.price), size: num(x.size), time: num(x.ts) }));
    throw new Error(resp?.msg || 'unexpected Bitget public-fills response');
  } catch (e) {
    console.warn(`[MICRO] Bitget public fills ${symbol} failed: ${e.message}; trying Bybit.`);
  }
  const resp = await request(`https://api.bybit.com/v5/market/recent-trade?category=linear&symbol=${encodeURIComponent(symbol)}&limit=100`, 12000);
  const list = resp?.result?.list;
  if (resp?.retCode !== 0 || !Array.isArray(list)) throw new Error(`No public executed-trade flow available (${symbol})`);
  return normalizeTradeFlow(list, 'Bybit', x => ({ side: String(x.side || '').toLowerCase() === 'buy' ? 'buy' : 'sell', price: num(x.price), size: num(x.size), time: num(x.time) }));
}
function normalizeTradeFlow(rows, source, mapRow) {
  const trades = rows.map(mapRow).filter(x => (x.side === 'buy' || x.side === 'sell') && x.price > 0 && x.size > 0 && x.time > 0);
  if (!trades.length) throw new Error('No valid executed trades in public feed');
  const buyNotional = trades.filter(x => x.side === 'buy').reduce((a, x) => a + x.price * x.size, 0);
  const sellNotional = trades.filter(x => x.side === 'sell').reduce((a, x) => a + x.price * x.size, 0);
  const total = buyNotional + sellNotional;
  const newest = Math.max(...trades.map(x => x.time));
  return { buyNotional, sellNotional, deltaRatio: total ? (buyNotional - sellNotional) / total : 0,
    trades: trades.length, timestamp: newest, ageMs: Math.max(0, Date.now() - newest), source };
}
function evaluateOrderBook(book, direction) {
  if (!book || book.ageMs > CFG.bookMaxAgeMs) return { pass: false, reason: 'order-book snapshot stale or unavailable' };
  const pass = direction === 'BUY' ? book.imbalance >= CFG.orderBookBuyThreshold : book.imbalance <= CFG.orderBookSellThreshold;
  return { pass, imbalance: book.imbalance, spreadPct: book.spreadPct, source: book.source,
    reason: pass ? `depth imbalance confirms ${direction}` : `depth imbalance does not confirm ${direction}` };
}
function evaluateTradeFlow(flow, direction) {
  if (!flow || flow.ageMs > CFG.tapeMaxAgeMs) return { pass: false, reason: 'executed-trade feed stale or unavailable' };
  const pass = direction === 'BUY' ? flow.deltaRatio >= CFG.tapeDeltaThreshold : flow.deltaRatio <= -CFG.tapeDeltaThreshold;
  return { pass, deltaRatio: flow.deltaRatio, trades: flow.trades, source: flow.source,
    reason: pass ? `public executed-trade delta confirms ${direction}` : `public executed-trade delta does not confirm ${direction}` };
}

const TF_MS = { '4H': 4 * 60 * 60_000, '1H': 60 * 60_000, '15m': 15 * 60_000, '5m': 5 * 60_000 };
function onlyClosedCandles(candles, timeframe) {
  const duration = TF_MS[timeframe];
  if (!duration) return [];
  const cutoff = Date.now() - 1500; // small exchange publication grace
  return (candles || []).filter(c => Number(c.time) + duration <= cutoff);
}

function ema(values, period) {
  if (values.length < period) return null;
  const k = 2 / (period + 1);
  let v = values.slice(0, period).reduce((a, b) => a + b, 0) / period;
  for (let i = period; i < values.length; i++) v = values[i] * k + v * (1 - k);
  return v;
}
function atr(candles, period = 14) {
  if (candles.length < period + 1) return 0;
  const tr = [];
  for (let i = 1; i < candles.length; i++) {
    const c = candles[i], p = candles[i - 1];
    tr.push(Math.max(c.high - c.low, Math.abs(c.high - p.close), Math.abs(c.low - p.close)));
  }
  return tr.slice(-period).reduce((a, b) => a + b, 0) / period;
}
/**
 * Structural order-flow proxy. Uses closed-candle swing progression and an
 * OHLCV-derived pressure estimate. This is NOT exchange trade delta, footprint,
 * depth, or resting-order data; it is a transparent public-candle proxy.
 */
function analyzeOrderFlowStructure(candles) {
  const cs = candles || []; // caller supplies completed candles only
  if (cs.length < 45) return { direction: 'NEUTRAL', strength: 0, reason: 'insufficient closed candles' };
  const window = cs.slice(-40);
  const pivotHighs = [], pivotLows = [];
  for (let i = 2; i < window.length - 2; i++) {
    const c = window[i];
    if (c.high > window[i - 1].high && c.high > window[i - 2].high && c.high >= window[i + 1].high && c.high >= window[i + 2].high) pivotHighs.push(c.high);
    if (c.low < window[i - 1].low && c.low < window[i - 2].low && c.low <= window[i + 1].low && c.low <= window[i + 2].low) pivotLows.push(c.low);
  }
  const last = window.at(-1), prev = window.at(-2);
  const risingHighs = pivotHighs.length >= 2 && pivotHighs.at(-1) > pivotHighs.at(-2);
  const fallingHighs = pivotHighs.length >= 2 && pivotHighs.at(-1) < pivotHighs.at(-2);
  const risingLows = pivotLows.length >= 2 && pivotLows.at(-1) > pivotLows.at(-2);
  const fallingLows = pivotLows.length >= 2 && pivotLows.at(-1) < pivotLows.at(-2);
  const bullishStructure = risingHighs && risingLows;
  const bearishStructure = fallingHighs && fallingLows;

  // Estimate directional pressure from candle close location, weighted by volume.
  // A candle closing near its high contributes positive pressure; near its low, negative.
  let pressure = 0, totalVolume = 0;
  for (const c of window.slice(-20)) {
    const range = Math.max(c.high - c.low, 1e-12);
    const closeLocation = ((c.close - c.low) / range) * 2 - 1;
    pressure += closeLocation * c.volume;
    totalVolume += c.volume;
  }
  const pressureRatio = totalVolume ? pressure / totalVolume : 0;
  // Effort/result: unusually high volume with limited close-to-close progress
  // is treated as absorption context, not as a separate entry gate.
  const effortRows = window.slice(-12);
  const effortAvg = effortRows.reduce((a, c) => a + c.volume, 0) / Math.max(1, effortRows.length);
  const absorptionEvents = [];
  for (let i = 1; i < effortRows.length; i++) {
    const c = effortRows[i], p = effortRows[i - 1];
    const volRatio = effortAvg > 0 ? c.volume / effortAvg : 0;
    const movePct = p.close > 0 ? Math.abs(c.close - p.close) / p.close : 1;
    if (volRatio >= 1.5 && movePct <= 0.0015) {
      absorptionEvents.push({ volumeRatio: volRatio, movePct, candleDirection: c.close >= c.open ? 'BUY_EFFORT' : 'SELL_EFFORT' });
    }
  }
  const e20 = ema(window.map(c => c.close), 20);
  const e35 = ema(window.map(c => c.close), 35);
  const bullishPressure = pressureRatio >= 0.12;
  const bearishPressure = pressureRatio <= -0.12;
  const buyPass = bullishStructure && bullishPressure && last.close > prev.close && last.close > e20 && e20 > e35;
  const sellPass = bearishStructure && bearishPressure && last.close < prev.close && last.close < e20 && e20 < e35;
  const direction = buyPass ? 'BUY' : sellPass ? 'SELL' : 'NEUTRAL';
  const structureScore = bullishStructure || bearishStructure ? 35 : 0;
  const pressureScore = clamp(Math.abs(pressureRatio) * 45, 0, 35);
  const alignmentScore = direction !== 'NEUTRAL' ? 25 : 0;
  const strength = Math.round(clamp(30 + structureScore + pressureScore + alignmentScore, 0, 95));
  return {
    direction, strength, pressureRatio, bullishStructure, bearishStructure,
    swingHighs: pivotHighs.slice(-2), swingLows: pivotLows.slice(-2),
    effortResult: { absorptionEvents: absorptionEvents.slice(-4), count: absorptionEvents.length,
      note: 'OHLCV volume-effort versus price-result proxy; not proof of resting orders.' },
    reason: direction === 'BUY' ? 'higher-high / higher-low structure with positive volume-weighted candle pressure' :
      direction === 'SELL' ? 'lower-high / lower-low structure with negative volume-weighted candle pressure' :
      'structure and directional pressure are not aligned',
    dataType: 'OHLCV structural order-flow proxy; not actual executed order flow',
  };
}

/**
 * OHLCV candle-behaviour proxy for a directional trap/manipulation event.
 * The separate detectSweepReclaim() function is an additional mandatory gate.
 * This detector looks for a directional lure/extension followed by rejection,
 * failed continuation, engulfing pressure, and/or abnormal opposite volume.
 * Candle data cannot prove spoofed/fake resting orders; it only flags behaviour
 * consistent with a trap or failed auction.
 */
function detectFirstSideTrap(candles) {
  const cs = candles || []; // caller supplies completed candles only
  if (cs.length < 40) return null;
  const trigger = cs.at(-1);
  const prior = cs.slice(-7, -1);
  if (prior.length < 5) return null;
  const a = atr(cs);
  const range = Math.max(trigger.high - trigger.low, 1e-12);
  const body = trigger.close - trigger.open;
  const bodyRatio = Math.abs(body) / range;
  const upperWick = trigger.high - Math.max(trigger.open, trigger.close);
  const lowerWick = Math.min(trigger.open, trigger.close) - trigger.low;
  const avgVol = prior.reduce((sum, c) => sum + c.volume, 0) / prior.length;
  const volumeRatio = avgVol > 0 ? trigger.volume / avgVol : 0;
  const priorMove = prior.at(-1).close - prior[0].open;
  const priorMoveAtr = a > 0 ? priorMove / a : 0;
  const priorBull = priorMoveAtr >= 0.45;
  const priorBear = priorMoveAtr <= -0.45;
  const firstDirection = priorBull ? 'BUY' : priorBear ? 'SELL' : null;
  if (!firstDirection) return null;

  const reversalDirection = firstDirection === 'BUY' ? 'SELL' : 'BUY';
  const priorLast = prior.at(-1);
  const bearishEngulf = trigger.close < trigger.open && trigger.open >= priorLast.close && trigger.close <= priorLast.open;
  const bullishEngulf = trigger.close > trigger.open && trigger.open <= priorLast.close && trigger.close >= priorLast.open;
  const rejection = firstDirection === 'BUY'
    ? upperWick / range >= 0.28 && trigger.close < trigger.open
    : lowerWick / range >= 0.28 && trigger.close > trigger.open;
  const failedContinuation = firstDirection === 'BUY'
    ? trigger.high <= Math.max(...prior.map(c => c.high)) && trigger.close < priorLast.close
    : trigger.low >= Math.min(...prior.map(c => c.low)) && trigger.close > priorLast.close;
  const oppositeBody = firstDirection === 'BUY' ? body < 0 : body > 0;
  const volumeAnomaly = volumeRatio >= 1.20;
  const strongOppositeClose = firstDirection === 'BUY'
    ? trigger.close <= trigger.low + range * 0.42
    : trigger.close >= trigger.high - range * 0.42;

  // Require a real prior directional lure plus at least two independent
  // candle-behaviour clues. This is not a sweep/reclaim rule.
  const clues = [rejection, firstDirection === 'BUY' ? bearishEngulf : bullishEngulf,
    failedContinuation, volumeAnomaly && oppositeBody, strongOppositeClose && oppositeBody].filter(Boolean).length;
  if (clues < 2 || !oppositeBody) return null;

  const wickRatio = firstDirection === 'BUY' ? upperWick / range : lowerWick / range;
  const moveScore = clamp(Math.abs(priorMoveAtr) * 12, 0, 20);
  const wickScore = clamp(wickRatio * 35, 0, 25);
  const volumeScore = clamp((volumeRatio - 0.8) * 18, 0, 20);
  const behaviourScore = clamp(clues * 8, 0, 32);
  const score = Math.round(clamp(25 + moveScore + wickScore + volumeScore + behaviourScore, 0, 95));
  return {
    firstDirection, reversalDirection,
    type: `${firstDirection}-DIRECTION LURE / ${reversalDirection} TRAP-BEHAVIOUR`,
    score, volumeRatio, wickRatio, priorMoveAtr, clues,
    candleTime: trigger.time, candleClose: trigger.close,
    evidence: [
      `preceding ${firstDirection} directional extension ${Math.abs(priorMoveAtr).toFixed(2)} ATR`,
      rejection ? 'opposing wick rejection detected' : 'wick rejection not dominant',
      (firstDirection === 'BUY' ? bearishEngulf : bullishEngulf) ? 'opposite-direction engulfing candle detected' : 'no engulfing pattern',
      failedContinuation ? 'directional continuation failed to extend' : 'continuation failure not independently detected',
      `trigger-candle volume ${volumeRatio.toFixed(2)}x recent average`,
      `${clues} independent trap-behaviour clues detected`,
    ],
    analyticsOnly: true,
  };
}

function buildMomentum(candles, direction) {
  const cs = candles || [];
  if (cs.length < 30) return { pass: false, strength: 0, reason: 'insufficient candles' };
  const c = cs.at(-1), p = cs.at(-2), a = atr(cs);
  const closes = cs.map(x => x.close), e9 = ema(closes, 9), e21 = ema(closes, 21);
  const body = Math.abs(c.close - c.open);
  const range = Math.max(c.high - c.low, 1e-12);
  const bodyRatio = body / range;
  const up = c.close > c.open && c.close > p.close && c.close > e9 && e9 > e21 && c.close > (c.low + range * 0.65);
  const down = c.close < c.open && c.close < p.close && c.close < e9 && e9 < e21 && c.close < (c.low + range * 0.35);
  const directionalPass = direction === 'BUY' ? up : down;
  const impulse = a ? body / a : 0;
  const strength = Math.round(clamp(50 + bodyRatio * 25 + impulse * 12, 0, 98));
  const pass = directionalPass && strength >= 70;
  return { pass, strength,
    close: c.close, ema9: e9, ema21: e21, atr: a, bodyRatio,
    reason: pass ? `${direction} candle, EMA9/21 and close-location aligned` : `15m/5m candle momentum not confirmed for ${direction}` };
}

function detectSweepReclaim(candles, direction) {
  const cs = candles || [];
  if (cs.length < CFG.sweepLookback + 2) return { pass: false, reason: 'insufficient candles for sweep/reclaim' };
  const trigger = cs.at(-1), prior = cs.slice(-(CFG.sweepLookback + 1), -1);
  const priorHigh = Math.max(...prior.map(c => c.high));
  const priorLow = Math.min(...prior.map(c => c.low));
  const a = atr(cs);
  const range = Math.max(trigger.high - trigger.low, 1e-12);
  const upperWick = trigger.high - Math.max(trigger.open, trigger.close);
  const lowerWick = Math.min(trigger.open, trigger.close) - trigger.low;
  // SELL requires buy-side liquidity to be swept and reclaimed back below the range high.
  // BUY requires sell-side liquidity to be swept and reclaimed back above the range low.
  const sweptHigh = trigger.high > priorHigh && trigger.close < priorHigh && upperWick >= Math.max(a * CFG.sweepMinWickAtr, range * 0.12);
  const sweptLow = trigger.low < priorLow && trigger.close > priorLow && lowerWick >= Math.max(a * CFG.sweepMinWickAtr, range * 0.12);
  const pass = direction === 'SELL' ? sweptHigh : sweptLow;
  return { pass, direction, swept: direction === 'SELL' ? 'BUY-SIDE LIQUIDITY' : 'SELL-SIDE LIQUIDITY',
    priorHigh, priorLow, triggerHigh: trigger.high, triggerLow: trigger.low, close: trigger.close,
    reason: pass ? `${direction} sweep-and-reclaim confirmed` : `${direction} requires a completed candle to sweep and close back through the prior ${direction === 'SELL' ? 'high' : 'low'}` };
}
function evaluateOneHourCandle(candles, direction) {
  const cs = candles || [];
  if (cs.length < 22) return { pass: false, reason: 'insufficient 1H volume history' };
  const c = cs.at(-1), p = cs.at(-2), range = Math.max(c.high - c.low, 1e-12);
  const bodyRatio = Math.abs(c.close - c.open) / range;
  const avgVolume = cs.slice(-21, -1).reduce((a, x) => a + x.volume, 0) / 20;
  const volumeRatio = avgVolume > 0 ? c.volume / avgVolume : 0;
  const closeLocation = (c.close - c.low) / range;
  const directional = direction === 'BUY'
    ? c.close > c.open && c.close > p.close && closeLocation >= 0.65
    : c.close < c.open && c.close < p.close && closeLocation <= 0.35;
  const pass = directional && bodyRatio >= 0.45 && volumeRatio >= 1.20;
  return { pass, bodyRatio, volumeRatio, closeLocation, candleTime: c.time, close: c.close,
    reason: pass ? `completed 1H ${direction} confirmation candle with ${volumeRatio.toFixed(2)}x average volume` : '1H direction candle/body/volume confirmation failed' };
}

function makeSetup(symbol, trap, h4, h1, m15, m5, micro) {
  const direction = trap.reversalDirection;
  const structurePass = h4.direction === direction && h1.direction === direction;
  const momentum15 = buildMomentum(m15, direction);
  const momentum5 = buildMomentum(m5, direction);
  const sweepReclaim = detectSweepReclaim(m15, direction);
  const oneHourCandle = evaluateOneHourCandle(h1, direction);
  const orderBook = evaluateOrderBook(micro.orderBook, direction);
  const tradeFlow = evaluateTradeFlow(micro.tradeFlow, direction);
  // All four new market-structure gates are mandatory. The tier only scales
  // the suggested allocation after every mandatory gate has passed.
  if (!structurePass || !momentum15.pass || !momentum5.pass || !sweepReclaim.pass ||
      !oneHourCandle.pass || !orderBook.pass || !tradeFlow.pass) return null;

  const cs = m5, last = cs.at(-1), a = atr(cs);
  const entry = last.close;
  const recent = cs.slice(-12);
  const rawStop = direction === 'BUY' ? Math.min(...recent.map(c => c.low)) - a * 0.15
                                      : Math.max(...recent.map(c => c.high)) + a * 0.15;
  const risk = Math.abs(entry - rawStop);
  if (!risk || risk / entry > 0.035) return null;
  const stop = rawStop;
  const sign = direction === 'BUY' ? 1 : -1;
  const tp1 = entry + sign * risk * 1.5;
  const tp2 = entry + sign * risk * 2.5;
  const tp3 = entry + sign * risk * 3.5;
  const rawScore = trap.score * 0.15 + h4.strength * 0.10 + h1.strength * 0.10 +
    momentum15.strength * 0.10 + momentum5.strength * 0.10 +
    (sweepReclaim.pass ? 100 : 0) * 0.15 + (oneHourCandle.pass ? 100 : 0) * 0.10 +
    clamp(Math.abs(micro.orderBook.imbalance - 0.5) * 500, 0, 100) * 0.10 +
    clamp(Math.abs(micro.tradeFlow.deltaRatio) * 500, 0, 100) * 0.10;
  const score = Math.round(clamp(rawScore, 0, 100));
  const positionAllocation = score >= CFG.positionTier100 ? 100 : score >= CFG.positionTier75 ? 75 : score >= CFG.positionTier50 ? 50 : 0;
  if (!positionAllocation) return null;
  return { symbol, direction, score, positionAllocation, firstDirection: trap.firstDirection, trap, entry, stop, targets: [tp1, tp2, tp3],
    riskPct: risk / entry * 100, timeframeBias: { '4H': h4.direction, '1H': h1.direction },
    momentum: { '15M': momentum15, '5M': momentum5 }, sweepReclaim, oneHourCandle,
    microstructure: { orderBook, tradeFlow }, createdAt: new Date().toISOString(),
    structure: { '4H': h4, '1H': h1 },
    note: 'Mandatory gates: 15M sweep/reclaim, live order-book imbalance, live public executed-trade delta, completed 1H direction candle with at least 1.20x average volume, 4H/1H structure, and 15M/5M momentum. Position allocation conclusion is a 50/75/100% tier of the configured base risk, not account equity.' };
}

async function analyzeSymbol(symbol) {
  const [raw4h, raw1h, raw15m, raw5m, orderBook, tradeFlow] = await Promise.all([
    getCandles(symbol, CFG.timeframes.h4), getCandles(symbol, CFG.timeframes.h1),
    getCandles(symbol, CFG.timeframes.m15), getCandles(symbol, CFG.timeframes.m5),
    getOrderBook(symbol), getExecutedTradeFlow(symbol),
  ]);
  const h4 = onlyClosedCandles(raw4h, '4H');
  const h1 = onlyClosedCandles(raw1h, '1H');
  const m15 = onlyClosedCandles(raw15m, '15m');
  const m5 = onlyClosedCandles(raw5m, '5m');
  if (h4.length < 45 || h1.length < 45 || m15.length < 40 || m5.length < 30) {
    return { qualified: false, reason: `insufficient completed candles (4H=${h4.length}, 1H=${h1.length}, 15M=${m15.length}, 5M=${m5.length})`, symbol };
  }

  // The 15M closed OHLCV candles identify the primary-side lure and its failure.
  const trap = detectFirstSideTrap(m15);
  if (!trap) return { qualified: false, reason: 'no closed 15M candle evidence of a trapped/failed primary direction', symbol };

  // 4H and 1H structural order-flow must align with the opposite trade direction.
  const bias4h = analyzeOrderFlowStructure(h4);
  const bias1h = analyzeOrderFlowStructure(h1);
  const setup = makeSetup(symbol, trap, bias4h, bias1h, m15, m5, { orderBook, tradeFlow });
  return setup ? { qualified: true, setup } : {
    qualified: false,
    reason: 'one or more mandatory gates incomplete: 4H/1H structure, 15M/5M momentum, 15M sweep/reclaim, 1H candle+volume, order-book imbalance, or executed-trade delta',
    symbol, trap, bias4h: bias4h.direction, bias1h: bias1h.direction,
    structure4h: bias4h.reason, structure1h: bias1h.reason,
  };
}

function escapeHtml(s) { return String(s).replace(/[&<>"]/g, ch => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[ch])); }
function formatAlert(s) {
  const emoji = s.direction === 'BUY' ? '🟢' : '🔴';
  return [
    `⚔️ <b>OPPOSITION-TRAP — OPPOSITE DIRECTION CONFIRMED</b>`,
    `━━━━━━━━━━━━━━━━━━━━`,
    `${emoji} <b>${escapeHtml(s.symbol)} · ${s.direction}</b>  |  Score: <b>${s.score}/100</b>`,
    ``,
    `<b>FIRST-SIDE TRAP</b>`,
    `Lured direction: <b>${s.firstDirection}</b> → detected: <b>${escapeHtml(s.trap.type)}</b>`,
    `Trap evidence score: <b>${s.trap.score}/95</b> · Volume: ${s.trap.volumeRatio.toFixed(2)}x · clues: ${s.trap.clues}/5`,
    ...s.trap.evidence.map(x => `• ${escapeHtml(x)}`),
    ``,
    `<b>4H / 1H STRUCTURAL ORDER-FLOW (OHLCV VOLUME-PRESSURE PROXY)</b>`,
    `4H structure: <b>${s.timeframeBias['4H']}</b>  |  1H structure: <b>${s.timeframeBias['1H']}</b>`,
    `4H pressure: ${(s.structure['4H'].pressureRatio * 100).toFixed(0)}%  |  1H pressure: ${(s.structure['1H'].pressureRatio * 100).toFixed(0)}%`,
    `Structure: ${escapeHtml(s.structure['4H'].reason)}; ${escapeHtml(s.structure['1H'].reason)}`,
    `
<b>OHLC CANDLE-PATTERN CONFIRMATION</b>`,
    `15M momentum: <b>${s.momentum['15M'].strength}/100</b> · 5M momentum: <b>${s.momentum['5M'].strength}/100</b>`,
    `Both lower timeframes must independently score ≥70/100.`,
    ``,
    `<b>SWEEP / RECLAIM + 1H VOLUME CONFIRMATION</b>`,
    `Sweep/reclaim: <b>${s.sweepReclaim.pass ? 'PASS' : 'FAIL'}</b> · ${escapeHtml(s.sweepReclaim.swept)}`,
    `1H candle: <b>${s.oneHourCandle.pass ? 'PASS' : 'FAIL'}</b> · volume ${s.oneHourCandle.volumeRatio.toFixed(2)}x average · body ${(s.oneHourCandle.bodyRatio * 100).toFixed(0)}%`,
    ``,
    `<b>LIVE ORDER BOOK + EXECUTED ORDER FLOW</b>`,
    `Order book (${escapeHtml(s.microstructure.orderBook.source)}): bid depth ${(s.microstructure.orderBook.imbalance * 100).toFixed(1)}% · spread ${s.microstructure.orderBook.spreadPct.toFixed(3)}%`,
    `Public trade flow (${escapeHtml(s.microstructure.tradeFlow.source)}): delta ${(s.microstructure.tradeFlow.deltaRatio * 100).toFixed(1)}% · ${s.microstructure.tradeFlow.trades} fills`,
    ``,
    `<b>POSITION SIZE CONCLUSION</b>`,
    `<b>${s.positionAllocation}% of configured base risk</b> · confluence score ${s.score}/100`,
    ``,
    `<b>TRADE PLAN</b>`,
    `Immediate entry after confirmation (latest completed 5M close): <code>${fmt(s.entry)}</code>`,
    `Stop: <code>${fmt(s.stop)}</code>  (${s.riskPct.toFixed(2)}% risk distance)`,
    `TP1: <code>${fmt(s.targets[0])}</code>  |  TP2: <code>${fmt(s.targets[1])}</code>  |  TP3: <code>${fmt(s.targets[2])}</code>`,
    ``,
    `<i>All gates are mandatory: opposite-side trap, 4H/1H structure, 15M/5M momentum, 15M sweep-and-reclaim, completed 1H direction candle with volume, live order-book imbalance, and live public executed-trade delta. Position allocation is 50/75/100% of configured base risk by confluence score; it is not a guarantee or a percentage of account equity. Public book/fills are snapshots and may change before execution.</i>`,
    `UTC: ${new Date(s.createdAt).toISOString()}`,
  ].join('\n');
}

async function telegram(method, payload) {
  if (!CFG.telegramToken) throw new Error('Telegram bot token is missing (set TELEGRAM_TOKEN).');
  const url = `https://api.telegram.org/bot${CFG.telegramToken}/${method}`;
  return new Promise((resolve, reject) => {
    const body = Buffer.from(JSON.stringify(payload));
    const req = https.request(url, { method: 'POST', headers: {
      'Content-Type': 'application/json', 'Content-Length': body.length,
      'User-Agent': 'Two-Sword-Telegram/1.1',
    }, timeout: 20000 }, res => {
      let data = '';
      res.setEncoding('utf8'); res.on('data', c => data += c);
      res.on('end', () => {
        let out;
        try { out = JSON.parse(data); }
        catch { return reject(new Error(`Telegram returned non-JSON HTTP ${res.statusCode}: ${data.slice(0, 250)}`)); }
        if (res.statusCode < 200 || res.statusCode >= 300 || !out.ok) {
          const description = out.description || `HTTP ${res.statusCode}`;
          const retryAfter = out.parameters?.retry_after;
          const error = new Error(`Telegram ${method} failed (${res.statusCode}): ${description}`);
          if (retryAfter) error.retryAfter = Number(retryAfter);
          return reject(error);
        }
        resolve(out.result);
      });
    });
    req.on('timeout', () => req.destroy(new Error(`Telegram ${method} request timed out after 20 seconds`)));
    req.on('error', reject); req.write(body); req.end();
  });
}

async function telegramWithRetry(method, payload, attempts = 4) {
  let lastError;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    try {
      return await telegram(method, payload);
    } catch (e) {
      lastError = e;
      console.error(`[TELEGRAM] ${method} attempt ${attempt}/${attempts} failed: ${e.message}`);
      if (attempt < attempts) {
        const waitMs = e.retryAfter ? Math.min(30000, e.retryAfter * 1000) : Math.min(8000, 1000 * (2 ** (attempt - 1)));
        await sleep(waitMs);
      }
    }
  }
  throw lastError || new Error(`Telegram ${method} failed`);
}
async function sendAlert(setup) {
  if (!telegramBootDelivered) {
    console.warn(`[ALERT] ${setup.symbol} ${setup.direction} held: Telegram boot delivery is not confirmed.`);
    return false;
  }
  if (!CFG.telegramToken || !CFG.telegramChatId) return false;
  const key = `${setup.symbol}:${setup.direction}`;
  // One release per asset + direction across restarts; a new direction is a distinct setup.
  if (seenAlerts.has(key)) {
    console.log(`[DUPLICATE] ${key} already released previously; suppressing resend.`);
    return false;
  }
  const previous = cooldowns.get(key) || 0;
  if (Date.now() - previous < CFG.cooldownMs) return false;
  const sent = await telegramWithRetry('sendMessage', {
    chat_id: CFG.telegramChatId, text: formatAlert(setup),
    parse_mode: 'HTML', disable_web_page_preview: true,
  }, 4);
  if (!sent?.message_id) throw new Error('Telegram accepted no message_id; alert not recorded as delivered.');
  const sentAt = Date.now();
  cooldowns.set(key, sentAt);
  seenAlerts.set(key, sentAt);
  await saveAlertLedgerEntry(key, sentAt);
  console.log(`[TELEGRAM] ${setup.symbol} ${setup.direction} score=${setup.score} message_id=${sent.message_id}`);
  return true;
}

async function scanUniverse() {
  if (!telegramBootDelivered) {
    console.warn('[SCAN] Paused: Telegram boot message has not been confirmed delivered.');
    return;
  }
  if (scanBusy) {
    console.warn('[SCAN] Previous full-universe scan is still running; overlapping scan skipped.');
    return;
  }
  scanBusy = true;
  const stats = { at: new Date().toISOString(), symbols: 0, attempted: 0, checked: 0, alerts: 0, errors: 0, batches: 0, rejected: 0, rejectionReasons: {}, status: 'RUNNING' };
  try {
    const universe = await getUniverse();
    stats.symbols = universe.length;
    const totalBatches = Math.ceil(universe.length / CFG.cycleBatchSize);
    console.log(`[SCAN] Starting full-universe pass: ${universe.length} symbols | ${totalBatches} batches | ${CFG.cycleBatchSize} symbols/batch | ${CFG.scanConcurrency} concurrent symbols`);

    for (let offset = 0; offset < universe.length; offset += CFG.cycleBatchSize) {
      const batch = universe.slice(offset, offset + CFG.cycleBatchSize);
      const batchNo = Math.floor(offset / CFG.cycleBatchSize) + 1;
      let next = 0;
      let batchChecked = 0, batchErrors = 0, batchAlerts = 0;

      async function worker() {
        while (true) {
          const localIndex = next++;
          if (localIndex >= batch.length) return;
          const row = batch[localIndex];
          const globalIndex = offset + localIndex + 1;
          stats.attempted++;
          try {
            const result = await analyzeSymbol(row.symbol);
            stats.checked++;
            batchChecked++;
            if (result.qualified) {
              const sent = await sendAlert(result.setup);
              if (sent) { stats.alerts++; batchAlerts++; }
              console.log(`[SCAN] ${globalIndex}/${universe.length} batch ${batchNo}/${totalBatches} ${row.symbol}: QUALIFIED score=${result.setup.score}${sent ? ' | TELEGRAM SENT' : ' | not sent (cooldown/config)'}`);
            } else {
              stats.rejected++;
              const reason = result.reason || 'confirmation gates incomplete';
              stats.rejectionReasons[reason] = (stats.rejectionReasons[reason] || 0) + 1;
              console.log(`[SCAN] ${globalIndex}/${universe.length} batch ${batchNo}/${totalBatches} ${row.symbol}: REJECTED — ${reason}`);
            }
          } catch (e) {
            stats.errors++;
            batchErrors++;
            console.warn(`[SCAN] ${globalIndex}/${universe.length} batch ${batchNo}/${totalBatches} ${row.symbol}: ERROR — ${e.message}`);
          }
        }
      }

      await Promise.all(Array.from({ length: Math.min(CFG.scanConcurrency, batch.length) }, () => worker()));
      stats.batches++;
      console.log(`[BATCH] ${batchNo}/${totalBatches} complete | symbols=${batch.length} | checked=${batchChecked} | errors=${batchErrors} | alerts=${batchAlerts}`);
      if (offset + CFG.cycleBatchSize < universe.length) await sleep(CFG.cyclePauseMs);
    }
    stats.status = 'COMPLETE';
  } catch (e) {
    stats.status = 'ERROR'; stats.error = e.message;
    console.error('[SCAN] Full-universe cycle failed:', e.message);
  } finally {
    lastScan = stats;
    scanBusy = false;
    console.log(`[SCAN] ${stats.status}: attempted=${stats.attempted}/${stats.symbols}, checked=${stats.checked}, batches=${stats.batches}, alerts=${stats.alerts}, errors=${stats.errors}`);
  }
}
async function handleTelegramCommands() {
  if (!CFG.telegramToken || !CFG.telegramPolling || telegramPollBusy) return;
  telegramPollBusy = true;
  try {
    const updates = await telegram('getUpdates', { offset: telegramOffset, timeout: 0, allowed_updates: ['message'] });
    for (const u of updates || []) {
      telegramOffset = Math.max(telegramOffset, Number(u.update_id) + 1);
      const msg = u.message, text = String(msg?.text || '').trim();
      if (!msg || !text.startsWith('/')) continue;
      if (CFG.telegramChatId && String(msg.chat?.id) !== CFG.telegramChatId) continue;
      const [command, arg] = text.split(/\s+/, 2);
      if (/^\/(status|twosword_status)(@\w+)?$/i.test(command)) {
        await telegram('sendMessage', { chat_id: msg.chat.id, text:
          `⚔️ OPPOSITION-TRAP STATUS\nState: ${scanBusy ? 'SCANNING' : 'IDLE'}\nLast scan: ${lastScan.at || 'not yet'}\nChecked: ${lastScan.checked}/${lastScan.symbols}\nAlerts: ${lastScan.alerts}\nErrors: ${lastScan.errors}`, });
      } else if (/^\/scan(@\w+)?$/i.test(command)) {
        scanUniverse().catch(() => {});
        await telegram('sendMessage', { chat_id: msg.chat.id, text: '⚔️ Opposition-Trap scan queued.' });
      } else if (/^\/twosword(@\w+)?$/i.test(command) && arg) {
        const symbol = arg.toUpperCase().replace(/[^A-Z0-9]/g, '');
        const normalized = symbol.endsWith(CFG.quote) ? symbol : `${symbol}${CFG.quote}`;
        try {
          const r = await analyzeSymbol(normalized);
          await telegram('sendMessage', { chat_id: msg.chat.id, text: r.qualified ? formatAlert(r.setup) :
            `⚔️ ${normalized}: no release. ${r.reason || 'Opposite-direction conditions incomplete.'}`, parse_mode: 'HTML' });
        } catch (e) {
          await telegram('sendMessage', { chat_id: msg.chat.id, text: `Scan error ${normalized}: ${e.message}` });
        }
      } else if (/^\/help(@\w+)?$/i.test(command)) {
        await telegram('sendMessage', { chat_id: msg.chat.id, text:
          '/status — engine status\n/scan — trigger full-universe scan\n/twosword BTCUSDT — analyze one symbol\n/help — commands' });
      }
    }
  } catch (e) {
    if (!/Conflict|terminated by other getUpdates request/i.test(e.message)) console.warn('[TELEGRAM POLL]', e.message);
  } finally {
    telegramPollBusy = false;
  }
}

function startServer() {
  const server = http.createServer((req, res) => {
    if (req.url === '/health' || req.url === '/') {
      const body = JSON.stringify({ ok: true, engine: 'OPPOSITION-TRAP', scanBusy, lastScan, config: {
        productType: CFG.productType, quote: CFG.quote, batchSize: CFG.cycleBatchSize, concurrency: CFG.scanConcurrency, scanIntervalMs: CFG.scanIntervalMs,
        telegramConfigured: Boolean(CFG.telegramToken && CFG.telegramChatId), telegramBootDelivered, neonLedgerReady, uniqueAlertKeys: seenAlerts.size,
      } });
      res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(body); return;
    }
    res.writeHead(404); res.end('Not found');
  });
  server.listen(CFG.port, CFG.host, () => console.log(`[SERVER] health endpoint on ${CFG.host}:${CFG.port}`));
}

async function sendTelegramBootReport() {
  console.log('[TELEGRAM] Startup notification check beginning.');
  const missing = [
    !CFG.telegramToken ? 'TELEGRAM_TOKEN (or TELEGRAM_BOT_TOKEN / BOT_TOKEN)' : null,
    !CFG.telegramChatId ? 'TELEGRAM_CHAT_ID (or TELEGRAM_TARGET_CHAT_ID / CHAT_ID)' : null,
  ].filter(Boolean);
  if (missing.length) {
    console.error(`[TELEGRAM] BOOT MESSAGE NOT SENT — missing environment variable(s): ${missing.join('; ')}.`);
    console.error('[TELEGRAM] Add the variables to the deployed service environment and restart/redeploy.');
    return false;
  }

  const bootText = [
    '⚔️ OPPOSITION-TRAP ENGINE — BOOT CONFIRMATION',
    'Status: ONLINE',
    `Started: ${new Date().toISOString()}`,
    `Universe: full ${CFG.quote} perpetual universe`,
    `Batch size: ${CFG.cycleBatchSize}`,
    `Concurrency: ${CFG.scanConcurrency}`,
    `Scan interval: ${Math.round(CFG.scanIntervalMs / 1000)} seconds`,
    'Qualification: closed 15M OHLCV trap/failure -> opposite direction; 4H + 1H structural order-flow and 15M + 5M momentum must agree.',
    'Entry: immediate at latest completed 5M close after all confirmations.',
    'Required: sweep/reclaim, live order book, public executed-trade flow, 1H direction candle + volume; position allocation tier 50/75/100.',
    'Telegram delivery: startup message sent directly to this chat.',
  ].join('\n');

  try {
    // Send directly first. getMe is deliberately not a prerequisite: a valid
    // sendMessage is the actual end-to-end proof that the configured chat works.
    const sent = await telegramWithRetry('sendMessage', {
      chat_id: CFG.telegramChatId,
      text: bootText,
      disable_web_page_preview: true,
      disable_notification: false,
    }, 4);
    telegramBootDelivered = Boolean(sent?.message_id);
    console.log(`[TELEGRAM] BOOT MESSAGE DELIVERED. chat_id=${CFG.telegramChatId} message_id=${sent?.message_id ?? 'accepted'}`);

    try {
      const me = await telegram('getMe', {});
      console.log(`[TELEGRAM] Authenticated bot: @${me.username || me.first_name || 'unknown'}`);
    } catch (e) {
      console.warn(`[TELEGRAM] Boot message was delivered, but getMe diagnostic failed: ${e.message}`);
    }
    return true;
  } catch (e) {
    telegramBootDelivered = false;
    console.error(`[TELEGRAM] BOOT MESSAGE FAILED AFTER RETRIES: ${e.message}`);
    console.error('[TELEGRAM] Verify: token is copied exactly; the user has pressed Start in the bot DM; chat ID is correct; bot is a member/admin if this is a group/channel; hosting allows outbound HTTPS to api.telegram.org.');
    return false;
  }
}
async function sendScanIssueReport(stats) {
  if (!CFG.telegramToken || !CFG.telegramChatId) return;
  // Telegram is reserved for boot confirmation and qualified setup alerts.
  // Scan rejections and their reasons remain server-log diagnostics only.
  // Runtime error reports are also disabled by default to avoid unsolicited messages.
  if (!CFG.telegramScanIssueReports || !stats.errors) return;
  const lines = [
    '⚔️ OPPOSITION-TRAP — RUNTIME ISSUE',
    `Status: ${stats.status}`,
    `Universe: ${stats.symbols} | Attempted: ${stats.attempted} | Checked: ${stats.checked}`,
    `Batches: ${stats.batches} | Alerts sent: ${stats.alerts} | Errors: ${stats.errors}`,
    'One or more symbol scans failed. Check the server logs for technical errors.',
  ];
  try {
    await telegram('sendMessage', { chat_id: CFG.telegramChatId, text: lines.join('\n'), disable_web_page_preview: true });
    console.log('[TELEGRAM] Runtime issue report delivered (without rejection details).');
  } catch (e) {
    console.error(`[TELEGRAM] Runtime issue delivery failed: ${e.message}`);
  }
}

async function main() {
  console.log('============================================================');
  console.log('OPPOSITION-TRAP ENGINE BUILD: WISPB-YBYTE-NEON-LOW-DB-2026-12-27');
  console.log('⚔️ OPPOSITION-TRAP standalone engine starting');
  console.log('Opposite trap -> 4H/1H structure + 15M/5M momentum + 15M sweep/reclaim + live order book + public trade delta + 1H candle/volume + 50/75/100 allocation tiers');
  console.log(`[CONFIG] Full universe | batch=${CFG.cycleBatchSize} | concurrency=${CFG.scanConcurrency} | interval=${Math.round(CFG.scanIntervalMs / 1000)}s`);
  console.log(`[TELEGRAM] token=${CFG.telegramToken ? 'present' : 'MISSING'} | chat_id=${CFG.telegramChatId ? 'present' : 'MISSING'} | polling=${CFG.telegramPolling}`);
  console.log('============================================================');

  const startTelegramPolling = () => {
    if (!CFG.telegramPolling || !CFG.telegramToken || startTelegramPolling.started) return;
    startTelegramPolling.started = true;
    handleTelegramCommands().catch(e => console.warn('[TELEGRAM POLL]', e.message));
    setInterval(() => handleTelegramCommands().catch(e => console.warn('[TELEGRAM POLL]', e.message)), 3000).unref();
  };

  const scheduleNext = () => {
    setTimeout(async () => {
      await scanUniverse();
      await sendScanIssueReport(lastScan);
      scheduleNext();
    }, CFG.scanIntervalMs).unref();
  };

  const startScanning = async () => {
    startTelegramPolling();
    await scanUniverse();
    await sendScanIssueReport(lastScan);
    scheduleNext();
  };

  // Restore duplicate-alert history from Neon before any setup can be released.
  await initNeonLedger();

  // Keep health endpoint available even while Telegram is being verified.
  startServer();
  telegramBootDelivered = await sendTelegramBootReport();
  if (!telegramBootDelivered) {
    console.error('[BOOT] Opposition-Trap scanning is PAUSED until Telegram boot delivery is confirmed. Verification retries every 60 seconds.');
    const retryBoot = async () => {
      if (telegramBootDelivered) return;
      telegramBootDelivered = await sendTelegramBootReport();
      if (telegramBootDelivered) {
        console.log('[BOOT] Telegram delivery confirmed. Opposition-Trap is now active.');
        await startScanning();
      } else {
        setTimeout(retryBoot, 60_000).unref();
      }
    };
    setTimeout(retryBoot, 60_000).unref();
    return;
  }

  console.log('[BOOT] Telegram boot message confirmed. Opposition-Trap is active and ready to send qualified opposite-direction setups.');
  await startScanning();
}

process.on('unhandledRejection', e => console.error('[UNHANDLED]', e?.message || e));
process.on('uncaughtException', e => { console.error('[FATAL]', e); });
main().catch(e => { console.error('[BOOT]', e); process.exitCode = 1; });
