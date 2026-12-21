#!/usr/bin/env node
'use strict';

/**
 * DEEPSCAN TWO-SWORD — standalone two-sided trap -> reversal engine
 *
 * Logic:
 * 1) Detect directional lure/trap behaviour from closed OHLCV candles (no
 *    sweep, reclaim, or retest requirement).
 * 2) Set the expected trade side opposite to the lured/current direction.
 * 3) Require 4H and 1H structural agreement on that opposite side.
 * 4) Require 15m and 5m directional momentum scores >= 70 independently.
 * 5) Build entry, invalidation stop, and risk-based targets; then alert Telegram.
 *
 * IMPORTANT DATA LIMIT:
 * This engine uses public OHLCV candles only. It does NOT read order books or
 * resting orders. "Fake-order / spoofing suspicion" is a candle/volume proxy
 * (failed continuation, wick rejection, engulfing behaviour, abnormal volume),
 * not proof that
 * an order was placed/cancelled. Order-flow analytics are optional context only;
 * they are never a qualification gate.
 */

const https = require('https');
const http = require('http');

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
  minScore: Math.max(50, Math.min(100, Number(process.env.MIN_SCORE || 72))),
  cooldownMs: Math.max(60_000, Number(process.env.ALERT_COOLDOWN_MINUTES || 180) * 60_000),
  telegramToken: String(process.env.TELEGRAM_TOKEN || process.env.TELEGRAM_BOT_TOKEN || process.env.BOT_TOKEN || '').trim(),
  telegramChatId: String(process.env.TELEGRAM_CHAT_ID || process.env.TELEGRAM_TARGET_CHAT_ID || process.env.CHAT_ID || '').trim(),
  telegramPolling: String(process.env.TELEGRAM_COMMAND_POLLING || 'true').toLowerCase() !== 'false',
  port: Number(process.env.PORT || 10000),
  host: process.env.HOST || '0.0.0.0',
  candles: 120,
  timeframes: { h4: '4H', h1: '1H', m15: '15m', m5: '5m' },
};

const sleep = ms => new Promise(r => setTimeout(r, ms));
const num = (v, d = 0) => Number.isFinite(Number(v)) ? Number(v) : d;
const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
const fmt = (v, p = 6) => Number(v).toLocaleString('en-US', { maximumFractionDigits: p });
const cooldowns = new Map();
const seenAlerts = new Map();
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
  const rows = await bitget(`/api/v2/mix/market/candles?symbol=${encodeURIComponent(symbol)}&productType=${encodeURIComponent(CFG.productType)}&granularity=${encodeURIComponent(granularity)}&limit=${CFG.candles}`);
  if (!Array.isArray(rows)) throw new Error(`${symbol} ${granularity}: candle response not an array`);
  return rows.map(r => ({
    time: num(r[0]), open: num(r[1]), high: num(r[2]), low: num(r[3]),
    close: num(r[4]), volume: num(r[5]), quoteVolume: num(r[6]),
  })).filter(c => c.open > 0 && c.high >= c.low && c.close > 0)
    .sort((a, b) => a.time - b.time);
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
  const cs = candles.slice(0, -1); // ignore the still-forming candle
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
    reason: direction === 'BUY' ? 'higher-high / higher-low structure with positive volume-weighted candle pressure' :
      direction === 'SELL' ? 'lower-high / lower-low structure with negative volume-weighted candle pressure' :
      'structure and directional pressure are not aligned',
    dataType: 'OHLCV structural order-flow proxy; not actual executed order flow',
  };
}

/**
 * OHLCV candle-behaviour proxy for a directional trap/manipulation event.
 * No sweep, range break, reclaim, or retest is required. The detector looks
 * for a directional lure/extension followed by rejection, failed continuation,
 * engulfing pressure, and/or abnormal volume in the opposite direction.
 * Candle data cannot prove spoofed/fake resting orders; it only flags behaviour
 * consistent with a trap or failed auction.
 */
function detectFirstSideTrap(candles) {
  const cs = candles.slice(0, -1); // closed candles only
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
  const cs = candles.slice(0, -1);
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

function makeSetup(symbol, trap, h4, h1, m15, m5) {
  const direction = trap.reversalDirection;
  const structurePass = h4.direction === direction && h1.direction === direction;
  const momentum15 = buildMomentum(m15, direction);
  const momentum5 = buildMomentum(m5, direction);
  if (!structurePass || !momentum15.pass || !momentum5.pass || momentum15.strength < 70 || momentum5.strength < 70 || trap.score < 60) return null;

  const cs = m5.slice(0, -1), last = cs.at(-1), a = atr(cs);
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
  const score = Math.round(clamp(trap.score * 0.25 + h4.strength * 0.20 + h1.strength * 0.20 +
    momentum15.strength * 0.175 + momentum5.strength * 0.175, 0, 98));
  if (score < CFG.minScore) return null;
  return { symbol, direction, score, firstDirection: trap.firstDirection, trap, entry, stop, targets: [tp1, tp2, tp3],
    riskPct: risk / entry * 100, timeframeBias: { '4H': h4.direction, '1H': h1.direction },
    momentum: { '15M': momentum15, '5M': momentum5 }, createdAt: new Date().toISOString(),
    structure: { '4H': h4, '1H': h1 },
    note: '4H and 1H structural order-flow proxies must agree opposite to the detected lure direction. OHLCV candle behaviour flags trap/manipulation-like failure without requiring a sweep or reclaim. Both 15M and 5M momentum scores must be at least 70. Actual spoofed orders cannot be proven from candles.' };
}

async function analyzeSymbol(symbol) {
  const [h4, h1, m15, m5] = await Promise.all([
    getCandles(symbol, CFG.timeframes.h4), getCandles(symbol, CFG.timeframes.h1),
    getCandles(symbol, CFG.timeframes.m15), getCandles(symbol, CFG.timeframes.m5),
  ]);
  const trap = detectFirstSideTrap(m15);
  if (!trap) return { qualified: false, reason: 'no qualifying directional trap/manipulation candle behaviour', symbol };
  const [bias4h, bias1h] = [analyzeOrderFlowStructure(h4), analyzeOrderFlowStructure(h1)];
  const setup = makeSetup(symbol, trap, bias4h, bias1h, m15, m5);
  return setup ? { qualified: true, setup } : { qualified: false, reason: 'structural order-flow or OHLC candle confirmation incomplete', symbol,
    trap, bias4h: bias4h.direction, bias1h: bias1h.direction, structure4h: bias4h.reason, structure1h: bias1h.reason };
}

function escapeHtml(s) { return String(s).replace(/[&<>"]/g, ch => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[ch])); }
function formatAlert(s) {
  const emoji = s.direction === 'BUY' ? '🟢' : '🔴';
  return [
    `⚔️ <b>DEEPSCAN TWO-SWORD — REVERSAL CONFIRMED</b>`,
    `━━━━━━━━━━━━━━━━━━━━`,
    `${emoji} <b>${escapeHtml(s.symbol)} · ${s.direction}</b>  |  Score: <b>${s.score}/100</b>`,
    ``,
    `<b>FIRST-SIDE TRAP</b>`,
    `Lured direction: <b>${s.firstDirection}</b> → detected: <b>${escapeHtml(s.trap.type)}</b>`,
    `Trap analytics: <b>${s.trap.score}/95</b> · Volume: ${s.trap.volumeRatio.toFixed(2)}x · clues: ${s.trap.clues}/5`,
    ...s.trap.evidence.map(x => `• ${escapeHtml(x)}`),
    ``,
    `<b>STRUCTURAL ORDER-FLOW PROXY</b>`,
    `4H structure: <b>${s.timeframeBias['4H']}</b>  |  1H structure: <b>${s.timeframeBias['1H']}</b>`,
    `4H pressure: ${(s.structure['4H'].pressureRatio * 100).toFixed(0)}%  |  1H pressure: ${(s.structure['1H'].pressureRatio * 100).toFixed(0)}%`,
    `Structure: ${escapeHtml(s.structure['4H'].reason)}; ${escapeHtml(s.structure['1H'].reason)}`,
    `
<b>OHLC CANDLE-PATTERN CONFIRMATION</b>`,
    `15M momentum: <b>${s.momentum['15M'].strength}/100</b> · 5M momentum: <b>${s.momentum['5M'].strength}/100</b>`,
    `Both lower timeframes must independently score ≥70/100.`,
    ``,
    `<b>TRADE PLAN</b>`,
    `Entry: <code>${fmt(s.entry)}</code>`,
    `Stop: <code>${fmt(s.stop)}</code>  (${s.riskPct.toFixed(2)}% risk distance)`,
    `TP1: <code>${fmt(s.targets[0])}</code>  |  TP2: <code>${fmt(s.targets[1])}</code>  |  TP3: <code>${fmt(s.targets[2])}</code>`,
    ``,
    `<i>4H and 1H structure must agree in the reversal direction. OHLCV candle behaviour identifies trap-like rejection/failed continuation; no sweep or reclaim is required. 15M and 5M momentum must each score at least 70/100. These are technical scores, not win probabilities. Candle proxies cannot prove spoofing or fake resting orders.</i>`,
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
  if (!CFG.telegramToken || !CFG.telegramChatId) {
    console.log('[ALERT] Telegram credentials missing; qualified setup logged only.');
    console.log(formatAlert(setup).replace(/<[^>]+>/g, ''));
    return false;
  }
  const key = `${setup.symbol}:${setup.direction}`;
  const previous = cooldowns.get(key) || 0;
  if (Date.now() - previous < CFG.cooldownMs) return false;
  await telegram('sendMessage', { chat_id: CFG.telegramChatId, text: formatAlert(setup), parse_mode: 'HTML', disable_web_page_preview: true });
  cooldowns.set(key, Date.now());
  console.log(`[TELEGRAM] ${setup.symbol} ${setup.direction} score=${setup.score}`);
  return true;
}

async function scanUniverse() {
  if (scanBusy) {
    console.warn('[SCAN] Previous full-universe scan is still running; overlapping scan skipped.');
    return;
  }
  scanBusy = true;
  const stats = { at: new Date().toISOString(), symbols: 0, attempted: 0, checked: 0, alerts: 0, errors: 0, batches: 0, rejected: 0, rejectionReasons: {}, status: 'RUNNING' };
  try {
    const universe = await getUniverse(true);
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
          `⚔️ TWO-SWORD STATUS\nState: ${scanBusy ? 'SCANNING' : 'IDLE'}\nLast scan: ${lastScan.at || 'not yet'}\nChecked: ${lastScan.checked}/${lastScan.symbols}\nAlerts: ${lastScan.alerts}\nErrors: ${lastScan.errors}`, });
      } else if (/^\/scan(@\w+)?$/i.test(command)) {
        scanUniverse().catch(() => {});
        await telegram('sendMessage', { chat_id: msg.chat.id, text: '⚔️ Two-Sword scan queued.' });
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
      const body = JSON.stringify({ ok: true, engine: 'DEEPSCAN TWO-SWORD', scanBusy, lastScan, config: {
        productType: CFG.productType, quote: CFG.quote, minScore: CFG.minScore, batchSize: CFG.cycleBatchSize, concurrency: CFG.scanConcurrency, scanIntervalMs: CFG.scanIntervalMs,
        telegramConfigured: Boolean(CFG.telegramToken && CFG.telegramChatId), telegramBootDelivered,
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
    '⚔️ TWO-SWORD ENGINE — BOOT MESSAGE',
    'Status: ONLINE',
    `Started: ${new Date().toISOString()}`,
    `Universe: full ${CFG.quote} perpetual universe`,
    `Batch size: ${CFG.cycleBatchSize}`,
    `Concurrency: ${CFG.scanConcurrency}`,
    `Scan interval: ${Math.round(CFG.scanIntervalMs / 1000)} seconds`,
    `Minimum setup score: ${CFG.minScore}/100`,
    'Qualification: existing 4H + 1H structure and 15M + 5M momentum gates unchanged.',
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
  // Routine clean scans do not generate repeated Telegram noise.
  if (!stats.errors) return;
  const topReasons = Object.entries(stats.rejectionReasons || {})
    .sort((a, b) => b[1] - a[1])
    .slice(0, 3)
    .map(([reason, count]) => `• ${count}x ${reason}`);
  const lines = [
    '⚔️ DEEPSCAN TWO-SWORD — SCAN REPORT',
    `Status: ${stats.status}`,
    `Universe: ${stats.symbols} | Attempted: ${stats.attempted} | Checked: ${stats.checked}`,
    `Batches: ${stats.batches} | Rejected: ${stats.rejected || 0} | Alerts sent: ${stats.alerts} | Errors: ${stats.errors}`,
    '',
    stats.errors ? 'ISSUES: One or more symbol scans failed. Review the server log for the individual ERROR lines.' :
      'ISSUES: No runtime scan errors were recorded.',
    ...(topReasons.length ? ['', 'Most common rejection reasons:', ...topReasons] : []),
    '',
    stats.errors ? 'Action: inspect the symbol-specific ERROR messages and exchange/API responses.' :
      'Interpretation: rejected symbols did not satisfy the existing strict setup gates; this is not a server failure.',
  ];
  try {
    await telegram('sendMessage', { chat_id: CFG.telegramChatId, text: lines.join('\n'), disable_web_page_preview: true });
    console.log('[TELEGRAM] Scan diagnostic report delivered.');
  } catch (e) {
    console.error(`[TELEGRAM] Scan diagnostic delivery failed: ${e.message}`);
  }
}

async function main() {
  console.log('============================================================');
  console.log('TWO-SWORD ENGINE BUILD: TELEGRAM-BOOT-FIX-2026-12-21');
  console.log('⚔️ DEEPSCAN TWO-SWORD standalone engine starting');
  console.log(`4H + 1H opposite structural agreement | OHLC trap/manipulation behaviour (no sweep/reclaim gate) | 15M + 5M momentum >=70% each | min score ${CFG.minScore}`);
  console.log(`[CONFIG] Full universe | batch=${CFG.cycleBatchSize} | concurrency=${CFG.scanConcurrency} | interval=${Math.round(CFG.scanIntervalMs / 1000)}s`);
  console.log(`[TELEGRAM] token=${CFG.telegramToken ? 'present' : 'MISSING'} | chat_id=${CFG.telegramChatId ? 'present' : 'MISSING'} | polling=${CFG.telegramPolling}`);
  console.log('============================================================');

  // Bring up health endpoint first, then deliver the boot message before the
  // potentially long scan begins. The boot function logs all delivery failures.
  startServer();
  await sendTelegramBootReport();

  if (CFG.telegramPolling && CFG.telegramToken) {
    // Poll immediately, then continue at a guarded interval.
    handleTelegramCommands().catch(e => console.warn('[TELEGRAM POLL]', e.message));
    setInterval(() => handleTelegramCommands().catch(e => console.warn('[TELEGRAM POLL]', e.message)), 3000).unref();
  }

  await scanUniverse();
  await sendScanIssueReport(lastScan);

  const scheduleNext = () => {
    setTimeout(async () => {
      await scanUniverse();
      await sendScanIssueReport(lastScan);
      scheduleNext();
    }, CFG.scanIntervalMs).unref();
  };
  scheduleNext();
}
process.on('unhandledRejection', e => console.error('[UNHANDLED]', e?.message || e));
process.on('uncaughtException', e => { console.error('[FATAL]', e); });
main().catch(e => { console.error('[BOOT]', e); process.exitCode = 1; });
