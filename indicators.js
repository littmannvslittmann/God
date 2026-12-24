'use strict';

const http      = require('http');
const WebSocket = require('ws');

/**
 * Deriv EMA/KAMA/RSI Adaptive Zones Indicator - Node.js version (Railway)
 *
 * Runs 24/7 as a background worker and sends alerts to Telegram.
 * Configure with environment variables (Railway -> your service -> Variables):
 *   TELEGRAM_BOT_TOKEN   (required)  token from @BotFather
 *   TELEGRAM_CHAT_ID     (required)  chat that receives the alerts
 *   DERIV_WS_URL         (optional)  override the Deriv WebSocket endpoint
 *   PORT                 (set by Railway) small status page + /health
 */

// ─── Telegram configuration ───────────────────────────────────────────────────
// Hardcoded below. Railway variables TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID override them if set.
// Keep the GitHub repo PRIVATE, anyone who can read this file can use the bot.
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN || '8809509406:AAEOH2jrzNJNkrDPSh0EvN5pAO9qdMuJpB8';
const TELEGRAM_CHAT_ID   = process.env.TELEGRAM_CHAT_ID   || '6456659526';

// ─── Logging (console + in-memory buffer for the status page) ─────────────────
const MAX_LOG_LINES = 300;
const logBuffer     = [];   // newest first
const _log   = console.log.bind(console);
const _error = console.error.bind(console);

const redact = text => TELEGRAM_BOT_TOKEN ? text.split(TELEGRAM_BOT_TOKEN).join('***') : text;

function remember(text) {
  logBuffer.unshift(text);
  if (logBuffer.length > MAX_LOG_LINES) logBuffer.length = MAX_LOG_LINES;
}
console.log   = (...a) => { const t = redact(a.join(' ')); _log(t);   remember(t); };
console.error = (...a) => { const t = redact(a.join(' ')); _error(t); remember(t); };

process.on('unhandledRejection', err => console.error('[Process] Unhandled rejection:', err && err.message || err));

// Note at the bottom of the RSI-zone messages
const ZONE_NOTES = [                      // shown as a numbered list under every zone alert
  "Remember that it's not a must for zones to be respected.",
  "I can't trade all setups, but I wait for a setup to form first."
];

// ─── Deriv WebSocket ──────────────────────────────────────────────────────────
// NOTE: This is the public endpoint for Deriv's Options Trading API, not the
// classic API this script's ticks_history/candles/ticks messages target.
// If candles/ticks stop coming through, that's likely why.
const API_URL = process.env.DERIV_WS_URL || 'wss://api.derivws.com/trading/v1/options/ws/public';
let ws;

// ─── Indicator Configuration ──────────────────────────────────────────────────
const COOLDOWN_CANDLES   = 2;        // Candles to wait before the EMA20 touch alert can fire again (max one alert per candle)

// ─── KAMA configuration ────────────────────────────────────────────────────────
// Kaufman Adaptive Moving Average. The period is the efficiency-ratio lookback;
// fast/slow are the usual KAMA smoothing limits (2 and 30).
const KAMA_FAST          = 2;
const KAMA_SLOW          = 30;

// Moving averages tracked by this script. `id` is the key used for state and alerts.
// (KAMA8 + EMA20)
const MAS = [
  { id: 'kama8',  type: 'kama', period: 8,  emoji: '8️⃣'   },
  { id: 'ema20',  type: 'ema',  period: 20, emoji: '2️⃣0️⃣' }
];
const MA_IDS            = MAS.map(m => m.id);
const TOUCH_ALERT_MAS   = [];                // MAs used to detect a "touch" and fire the touch alert at the candle close (DISABLED - put 'ema20' back in the list to enable)
const maById = id => MAS.find(m => m.id === id);
const maLabel = id => id.toUpperCase();

// ─── Pullback candle-streak configuration ──────────────────────────────────────
const PULLBACK_ENABLED  = false;     // false = pullback streak alert DISABLED (set true to turn it back on)
const PULLBACK_MA_ID  = 'kama8';   // MA used to gauge trend side for the pullback alert (must be an id in MAS)
const PULLBACK_STREAK_LEN   = 2;       // Consecutive pullback candles required to fire
const PULLBACK_COOLDOWN_CANDLES = 1;   // Closed candles to wait before the pullback alert can fire again
const PULLBACK_EMOJIS = {
  redPullback:   '🔴',   // uptrend (price above the MA): red candles that still close at/above it
  greenPullback: '🟢'    // downtrend (price below the MA): green candles that still close at/below it
};

// ─── Consecutive same-colour candle configuration ──────────────────────────────
// Independent of KAMA and of the pullback streak: fires whenever N closed
// candles in a row share the same colour, anywhere on the chart.
const CONSECUTIVE_ENABLED    = false;  // false = same-colour candle alert DISABLED (set true to turn it back on)
const CONSECUTIVE_CANDLE_LEN = 3;      // Same-colour candles in a row required to fire
const CONSECUTIVE_EMOJIS = {
  bullish: '🟢',
  bearish: '🔴'
};

// ─── RSI Adaptive Zones configuration (port of AdaptiveRSI "RSI adaptive zones", CC BY-NC-SA 4.0) ──
// Plain RSI (Wilder/RMA) on candle OHLC, with zones that adapt to the RSI length:
//   zone edge = 50 +/- 50 * tanh(z / sqrt(Length - 1))
//   Overbought / Oversold : inner edge z = sqrt(3) = 1.732  (RSI beyond it = overbought / oversold)
//   Resistance / Support  : z = 0.658 (inner edge) .. 1.0 (outer edge)
// Only two kinds of notification, both sent when the candle CLOSES:
//   1) ZONE TOUCH - the RSI range (high..low) touches Resistance, Support, Overbought or Oversold.
//   2) KAMA TOUCH - the RSI range (high..low) touches the KAMA drawn on the RSI.
const ARSI_LENGTH            = 14;      // RSI length
const ARSI_ALERT_ZONE_TOUCH  = true;   // alert when the RSI touches a zone
const ARSI_ALERT_KAMA_TOUCH  = false;   // alert when the RSI touches its KAMA
const ARSI_KAMA_LENGTH       = 8;      // length of the KAMA drawn on the RSI (uses KAMA_FAST / KAMA_SLOW above)
const ARSI_USE_WICKS         = true;   // zone touch: zones and KAMA: true = a wick counts as a touch; false = RSI close only
const ARSI_ALERT_ENTRY_ONLY  = true;   // true = only the first candle of a touch; false = every candle that is touching
const ARSI_EMA_LENGTH        = 21;     // length of the EMA drawn on the RSI (indicator default; smoothed in logit space like the Pine script)
const ARSI_ALERT_TREND_FLIP  = false;   // (DISABLED - set true to enable) alert when the RSI crosses its EMA: above = BULLISH, below = BEARISH
const ARSI_EMOJIS = {
  overbought: '🔥',
  oversold:   '🧊',
  resistance: '🧱',
  support:    '🛡️',
  kama:       '🎯',   // RSI touched its KAMA
  bullish:    '📈',   // RSI crossed above its EMA
  bearish:    '📉'    // RSI crossed below its EMA
};

// ─── Symbols & timeframes ─────────────────────────────────────────────────────
const SYMBOLS    = ['stpRNG'];   // Step Index (R_10 replaced, Volatility 25 disabled)
const TIMEFRAMES = ['15min'];

const timeframeMap = { '15min': 900 }; // 5 mins = 300 seconds

const displayNames = {
  'stpRNG':  'Step Index',
  'R_25':    'Volatility 25 Index',
  '15min':   '15 mins'
};

const MAX_HISTORICAL_CANDLES = 5000;

// ─── State ───────────────────────────────────────────────────────────────────
const historicalData        = {};
const currentCandles        = {};
const kamaNotificationState = {};
const kamaState             = {};
const streakState           = {};
const candleRunState        = {};  // same-colour candle run tracker, per symbol/timeframe
const arsiEvalTs            = {};  // timestamp of the last closed candle already checked by RSI Adaptive Zones, per symbol/timeframe
const lastClosedTs          = {};  // timestamp of the last closed candle already checked, per symbol/timeframe

function initState() {
  SYMBOLS.forEach(sym => {
    lastClosedTs[sym]          = {};
    arsiEvalTs[sym]            = {};
    historicalData[sym]        = {};
    currentCandles[sym]        = {};
    kamaNotificationState[sym]  = {};
    kamaState[sym]              = {};
    streakState[sym]           = {};
    candleRunState[sym]        = {};

    TIMEFRAMES.forEach(tf => {
      historicalData[sym][tf]        = [];
      currentCandles[sym][tf]        = null;
      streakState[sym][tf]           = { type: null, count: 0, lastAlertTimestamp: null, evaluatedCandle: null };
      candleRunState[sym][tf]        = { color: null, count: 0, alertSent: false };
      lastClosedTs[sym][tf]          = null;
      arsiEvalTs[sym][tf]            = null;

      kamaNotificationState[sym][tf] = {};
      MA_IDS.forEach(id => {
        kamaNotificationState[sym][tf][id] = {
          lastAlertTimestamp: null,
          notifSent: false
        };
      });
    });

    MA_IDS.forEach(id => {
      kamaState[sym][id] = null;
    });
  });
}

initState();

// ─── Telegram ────────────────────────────────────────────────────────────────
async function sendTelegramNotification(message, dedupKey) {
  if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID) {
    console.error('[Telegram] NOT SENT - TELEGRAM_BOT_TOKEN is not set. Alert was:', message);
    return;
  }

  const url  = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`;
  const body = JSON.stringify({ chat_id: TELEGRAM_CHAT_ID, text: message, parse_mode: 'Markdown' });

  try {
    const res  = await fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body });
    const data = await res.json();
    if (!data.ok) console.error('[Telegram] API error:', JSON.stringify(data));
    else          console.log(`[Telegram] Sent ✓ (${dedupKey})`);
  } catch (err) {
    console.error('[Telegram] Send failed:', err.message);
  }
}

// ─── Alert batching & message format ───────────────────────────────────────────
// Alerts raised on the same tick/candle (EMA touches, RSI zones, candle streaks) are collected and sent as ONE
// message that says what happened, e.g.
//   🧱 📈 *Volatility 25 Index* · 5 mins
//   • RSI entered the *Resistance zone* (RSI 61.40)
//   • RSI is now *BULLISH* - crossed above its EMA, in the *Resistance zone* (RSI 61.40 / EMA 59.80)
//
//   Notes:
//   1. Remember that it's not a must for zones to be respected.
//   2. I can't trade all setups, but I wait for a setup to form first.
// (Telegram "Markdown" mode: *bold*, _italic_.)
let alertBatch = null;
let replayMute = false;   // true while history is replayed for candles that were already handled

function startAlertBatch() { alertBatch = []; }

function formatAlert(batch) {
  const first   = batch[0];
  const tfLabel = displayNames[first.dedupKey.split(':')[1]];
  const head    = `${batch.map(a => a.emoji).join(' ')} *${first.symbolName}*` + (tfLabel ? ` · ${tfLabel}` : '');
  const lines   = batch.filter(a => a.detail).map(a => `• ${a.detail}`);

  const note = batch.some(a => a.note)
    ? `\n\n_Notes:_\n${ZONE_NOTES.map((n, k) => `${k + 1}. ${n}`).join('\n')}`
    : '';
  return head + (lines.length ? '\n' + lines.join('\n') : '') + note;
}

// detail = one line saying what happened; note = true adds the "zones are not a must" reminder
function queueAlert(emoji, symbolName, dedupKey, detail = null, note = false) {
  if (replayMute) return;
  const entry = { emoji, symbolName, dedupKey, detail, note };
  if (alertBatch) alertBatch.push(entry);
  else {
    const message = formatAlert([entry]);
    console.log(`\n${message}`);
    sendTelegramNotification(message, dedupKey);
  }
}

function flushAlertBatch() {
  const batch = alertBatch;
  alertBatch = null;
  if (!batch || batch.length === 0) return;

  const message = formatAlert(batch);
  const keys    = batch.map(a => a.dedupKey).join(' + ');
  console.log(`\n${message}`);
  sendTelegramNotification(message, keys);
}

// ─── KAMA helpers ─────────────────────────────────────────────────────────────
// One KAMA step. `closes` holds period+1 closes ending with the newest one.
//   ER = |net change over period| / (sum of absolute bar-to-bar changes)
//   SC = (ER * (fastSC - slowSC) + slowSC)^2
//   KAMA = prevKAMA + SC * (close - prevKAMA)
function kamaStep(prevKama, closes, period) {
  const newest = closes[period];
  const change = Math.abs(newest - closes[0]);
  let volatility = 0;
  for (let i = 1; i <= period; i++) volatility += Math.abs(closes[i] - closes[i - 1]);

  const er     = volatility === 0 ? 0 : change / volatility;
  const fastSC = 2 / (KAMA_FAST + 1);
  const slowSC = 2 / (KAMA_SLOW + 1);
  const sc     = Math.pow(er * (fastSC - slowSC) + slowSC, 2);

  return prevKama + sc * (newest - prevKama);
}

// KAMA value on every bar (null until enough bars exist). The first KAMA is seeded
// with the close of bar (period - 1), and the first real value lands on bar `period`.
function kamaSeries(closes, period) {
  const out = new Array(closes.length).fill(null);
  if (closes.length <= period) return out;

  let kama = closes[period - 1];
  for (let i = period; i < closes.length; i++) {
    kama = kamaStep(kama, closes.slice(i - period, i + 1), period);
    out[i] = kama;
  }
  return out;
}

function lastCloses(symbol, timeframe, count) {
  return historicalData[symbol][timeframe].slice(-count).map(c => c.close);
}

// EMA: seeded with the SMA of the first `period` closes, then
//   EMA = prevEMA + k * (close - prevEMA), k = 2 / (period + 1)
function emaStep(prevEma, close, period) {
  const k = 2 / (period + 1);
  return prevEma + k * (close - prevEma);
}

function emaSeries(closes, period) {
  const out = new Array(closes.length).fill(null);
  if (closes.length < period) return out;

  let ema = closes.slice(0, period).reduce((a, b) => a + b, 0) / period;
  out[period - 1] = ema;
  for (let i = period; i < closes.length; i++) {
    ema = emaStep(ema, closes[i], period);
    out[i] = ema;
  }
  return out;
}

// Series for any configured MA id
function maSeries(closes, id) {
  const ma = maById(id);
  return ma.type === 'ema' ? emaSeries(closes, ma.period) : kamaSeries(closes, ma.period);
}

// One step for any configured MA id. `closes` must end with the newest close.
function maStep(id, prev, closes) {
  const ma = maById(id);
  if (ma.type === 'ema') return emaStep(prev, closes[closes.length - 1], ma.period);
  return kamaStep(prev, closes, ma.period);
}

function maNeeded(id) {
  const ma = maById(id);
  return ma.type === 'ema' ? 1 : ma.period + 1;   // closes needed for one step
}

function initMA(symbol, closedCandles, id) {
  const data = closedCandles
    .filter(c => isFinite(c.close) && c.close > 0)
    .sort((a, b) => a.timestamp - b.timestamp);

  const ma = maById(id);
  const minBars = ma.type === 'ema' ? ma.period : ma.period + 1;
  if (data.length < minBars) { kamaState[symbol][id] = null; return; }

  const series = maSeries(data.map(c => c.close), id);
  kamaState[symbol][id] = series[series.length - 1];
}

function advanceMA(symbol, timeframe, id) {
  const prev = kamaState[symbol][id];
  if (prev === null) return;

  const closes = lastCloses(symbol, timeframe, maNeeded(id));
  if (closes.length < maNeeded(id)) return;

  kamaState[symbol][id] = maStep(id, prev, closes);
}

function getMA(symbol, id) {
  return kamaState[symbol][id];
}

// ─── Live MA value ──────────────────────────────────────────────────────────────
// The last closed MA stepped once with the current price (what a chart shows on the forming bar).
function liveMAValue(symbol, timeframe, id, livePrice) {
  const closedMA = getMA(symbol, id);
  if (closedMA === null) return null;
  const need   = maNeeded(id);
  const closes = (need > 1 ? lastCloses(symbol, timeframe, need - 1) : []).concat(livePrice);
  if (closes.length < need) return null;
  return maStep(id, closedMA, closes);
}

// ─── EMA touch detection (AT THE CANDLE CLOSE) ──────────────────────────────────────────────────────
// Runs once when a candle closes. Touch condition: the EMA value on that closed candle lies between
// (or exactly on) the candle's high and low. At most one alert per candle, and COOLDOWN_CANDLES candles
// must have passed since the previous alert for that MA.
function checkMATouchClosed(symbol, timeframe, id, closedCandle) {
  if (!TOUCH_ALERT_MAS.includes(id)) return;
  const ma = getMA(symbol, id);
  if (ma === null) return;
  if (!(closedCandle.low <= ma && closedCandle.high >= ma)) return;

  const state         = kamaNotificationState[symbol][timeframe][id];
  const granularity   = timeframeMap[timeframe];
  const candlesPassed = state.lastAlertTimestamp === null
    ? Infinity
    : (closedCandle.timestamp - state.lastAlertTimestamp) / granularity;

  if (candlesPassed < Math.max(1, COOLDOWN_CANDLES)) return;   // still cooling down

  state.lastAlertTimestamp = closedCandle.timestamp;
  state.notifSent          = true;
  const side = closedCandle.close > ma ? 'ABOVE' : closedCandle.close < ma ? 'BELOW' : 'ON';
  queueAlert(maById(id).emoji, displayNames[symbol] || symbol, `${symbol}:${timeframe}:${id}`,
    `Price touched the *${maLabel(id)}* (${ma.toFixed(2)}) and closed *${side}* it (high ${closedCandle.high.toFixed(2)}, low ${closedCandle.low.toFixed(2)}, close ${closedCandle.close.toFixed(2)})`);
}

const fmt2 = v => (v === null || v === undefined) ? 'N/A' : v.toFixed(2);

// ─── RSI Adaptive Zones (port of AdaptiveRSI "RSI adaptive zones", CC BY-NC-SA 4.0) ─────────────
// Invalid / not-yet-warmed-up values are null. Everything is computed from the OHLC of the candles.

// Zone edges (distance from the 50 line, in RSI points) for a given RSI length
function arsiZones(length) {
  const k      = 1 / Math.sqrt(Math.max(length - 1, 1e-9));
  const innerZ = Math.sqrt(3);                                  // reversal point
  const outerZ = Math.sqrt((5 + Math.sqrt(17)) / 2);            // tail threshold (~2.135)
  const bodyZ  = Math.sqrt((5 - Math.sqrt(17)) / 2);            // body threshold (~0.658)
  return {
    ins: 50 * Math.tanh(innerZ * k), out: 50 * Math.tanh(outerZ * k),   // overbought / oversold zone edges
    srIns: 50 * Math.tanh(bodyZ * k), srOut: 50 * Math.tanh(1.0 * k)    // support / resistance zone edges
  };
}

// Wilder RMA (Pine ta.rma): seeded with the SMA of the first `len` valid values, then recursive
function arsiRma(src, len) {
  const out = new Array(src.length).fill(null);
  let start = src.findIndex(v => v !== null);
  if (start < 0 || src.length - start < len) return out;
  let sum = 0;
  for (let i = start; i < start + len; i++) sum += src[i];
  out[start + len - 1] = sum / len;
  for (let i = start + len; i < src.length; i++) out[i] = (out[i - 1] * (len - 1) + src[i]) / len;
  return out;
}

// RSI candles for a list of candles {open, high, low, close, timestamp} (oldest first).
// RSI_x = 50 + 50 * (x - mid_x) / (max(vol_x, eps) * (Length - 1)), where the open/high/low versions
// blend the previous bar's smoothed values with the intrabar price (exactly as the Pine script does).
function arsiSeries(candles) {
  const n   = candles.length;
  const len = Math.max(2, ARSI_LENGTH);
  const SF  = 1 / len, EPS = 1e-10;
  const mk  = () => new Array(n).fill(null);
  const o = mk(), h = mk(), l = mk(), c = mk();

  const closes = candles.map(x => x.close);
  const absChg = closes.map((v, i) => i === 0 ? null : Math.abs(v - closes[i - 1]));
  const middle = arsiRma(closes, len);
  const vol    = arsiRma(absChg, len);

  const rsi = (price, mid, v) => 50 + 50 * ((price - mid) / (Math.max(v, EPS) * (len - 1)));

  for (let i = 0; i < n; i++) {
    if (middle[i] !== null && vol[i] !== null) c[i] = rsi(closes[i], middle[i], vol[i]);
    if (i === 0 || middle[i - 1] === null || vol[i - 1] === null) continue;
    const blendMid = p => (1 - SF) * middle[i - 1] + SF * p;
    const blendVol = p => (1 - SF) * vol[i - 1]    + SF * Math.abs(p - closes[i - 1]);
    o[i] = rsi(candles[i].open, blendMid(candles[i].open), blendVol(candles[i].open));
    h[i] = rsi(candles[i].high, blendMid(candles[i].high), blendVol(candles[i].high));
    l[i] = rsi(candles[i].low,  blendMid(candles[i].low),  blendVol(candles[i].low));
  }
  // EMA of the RSI, computed in logit space (so it never leaves 0-100) and converted back - as in the Pine script
  const ema = mk();
  const emaAlpha = 2 / (Math.max(1, ARSI_EMA_LENGTH) + 1);
  let lg = null;
  for (let i = 0; i < n; i++) {
    if (c[i] === null) continue;
    const x = Math.min(Math.max(c[i], EPS), 100 - EPS);
    const y = Math.log(x / (100 - x));
    lg = lg === null ? y : emaAlpha * y + (1 - emaAlpha) * lg;
    ema[i] = 100 * Math.exp(lg) / (1 + Math.exp(lg));
  }
  // KAMA of the RSI close (starts at the first valid RSI value)
  const kama  = mk();
  const first = c.findIndex(v => v !== null);
  if (first >= 0) kamaSeries(c.slice(first), ARSI_KAMA_LENGTH).forEach((v, i) => { kama[first + i] = v; });
  return { n, ts: candles.map(x => x.timestamp), o, h, l, c, ema, kama, zones: arsiZones(len) };
}

// Zones TOUCHED by bar i (its RSI range overlaps the zone; the close alone if ARSI_USE_WICKS is false).
// Order: from the top of the scale to the bottom.
function arsiTouchedAt(A, i) {
  if (i < 0 || i >= A.n || A.c[i] === null) return [];
  const top = ARSI_USE_WICKS ? A.h[i] : A.c[i];
  const bot = ARSI_USE_WICKS ? A.l[i] : A.c[i];
  if (top === null || bot === null) return [];
  const z = A.zones, t = [];
  if (top >= 50 + z.ins)                          t.push('overbought');   // open-ended: anything above the inner edge
  if (top >= 50 + z.srIns && bot <= 50 + z.srOut) t.push('resistance');
  if (top >= 50 - z.srOut && bot <= 50 - z.srIns) t.push('support');
  if (bot <= 50 - z.ins)                          t.push('oversold');     // open-ended: anything below the inner edge
  return t;
}

// Does the RSI on bar i touch its KAMA?
function arsiKamaTouchedAt(A, i) {
  if (i < 0 || i >= A.n || A.c[i] === null || A.kama[i] === null) return false;
  const top = ARSI_USE_WICKS ? A.h[i] : A.c[i];
  const bot = ARSI_USE_WICKS ? A.l[i] : A.c[i];
  if (top === null || bot === null) return false;
  // close-only mode: a touch means the RSI close reached or crossed the KAMA
  if (!ARSI_USE_WICKS) return A.kama[i - 1] !== null && (A.c[i - 1] - A.kama[i - 1]) * (A.c[i] - A.kama[i]) <= 0;
  return bot <= A.kama[i] && top >= A.kama[i];
}

// Booleans per zone (used for the logs): { overbought, oversold, resistance, support }
function arsiZonesAt(A, i) {
  const t = arsiTouchedAt(A, i);
  return { overbought: t.includes('overbought'), oversold: t.includes('oversold'),
           resistance: t.includes('resistance'), support: t.includes('support') };
}

// RSI vs its EMA on bar i: true = bullish (above), false = bearish (below), null = not available
function arsiTrendAt(A, i) {
  if (i < 0 || i >= A.n || A.c[i] === null || A.ema[i] === null) return null;
  return A.c[i] > A.ema[i];
}

// Name of the area the RSI value v sits in (labels as on the indicator)
function arsiZoneLabel(A, v) {
  const d = Math.abs(v - 50), z = A.zones, up = v >= 50;
  if (d > z.ins)   return up ? 'Overbought zone' : 'Oversold zone';
  if (d > z.srOut) return up ? 'Uptrend area (above the Resistance zone)' : 'Downtrend area (below the Support zone)';
  if (d >= z.srIns) return up ? 'Resistance zone' : 'Support zone';
  return 'Consolidation area (around the 50 line)';
}

// Signals on bar `i`: [{ key, emoji, detail }]
function arsiSignalsAt(A, i) {
  const zoneName = { overbought: 'Overbought zone', oversold: 'Oversold zone', resistance: 'Resistance zone', support: 'Support zone' };
  const sig = [];

  // 1) ZONE TOUCH
  if (ARSI_ALERT_ZONE_TOUCH) {
    const before = ARSI_ALERT_ENTRY_ONLY ? arsiTouchedAt(A, i - 1) : [];
    arsiTouchedAt(A, i).filter(z => !before.includes(z)).forEach(z => {
      sig.push({
        key: 'arsi-' + z, emoji: ARSI_EMOJIS[z], note: true,
        detail: `RSI touched the *${zoneName[z]}* (RSI high ${fmt2(A.h[i])}, low ${fmt2(A.l[i])}, close ${fmt2(A.c[i])})`
      });
    });
  }

  // 2) KAMA TOUCH
  if (ARSI_ALERT_KAMA_TOUCH && arsiKamaTouchedAt(A, i) &&
      !(ARSI_ALERT_ENTRY_ONLY && arsiKamaTouchedAt(A, i - 1))) {
    const side = A.c[i] > A.kama[i] ? 'ABOVE' : A.c[i] < A.kama[i] ? 'BELOW' : 'ON';
    sig.push({
      key: 'arsi-kama', emoji: ARSI_EMOJIS.kama,
      detail: `RSI touched its *KAMA${ARSI_KAMA_LENGTH}* (${fmt2(A.kama[i])}) and closed *${side}* it (RSI close ${fmt2(A.c[i])})`
    });
  }

  // RSI crosses its EMA: bullish above, bearish below - reported together with the zone the RSI is in
  if (ARSI_ALERT_TREND_FLIP) {
    const t = arsiTrendAt(A, i), tp = arsiTrendAt(A, i - 1);
    if (t !== null && tp !== null && t !== tp) {
      sig.push({
        key: t ? 'arsi-bullish' : 'arsi-bearish', emoji: ARSI_EMOJIS[t ? 'bullish' : 'bearish'],
        detail: `RSI is now *${t ? 'BULLISH' : 'BEARISH'}* - crossed ${t ? 'above' : 'below'} its EMA, in the *${arsiZoneLabel(A, A.c[i])}* ` +
                `(RSI ${fmt2(A.c[i])} / EMA ${fmt2(A.ema[i])})`
      });
    }
  }
  return sig;
}

function queueArsiSignals(symbol, timeframe, A, i) {
  arsiSignalsAt(A, i).forEach(s =>
    queueAlert(s.emoji, displayNames[symbol] || symbol, `${symbol}:${timeframe}:${s.key}`, s.detail, s.note === true));
}

// A candle just closed: check the newest closed bar (called inside the alert batch of that candle).
function checkArsiClosed(symbol, timeframe, A) {
  if (!A.n) return;
  arsiEvalTs[symbol][timeframe] = A.ts[A.n - 1];
  queueArsiSignals(symbol, timeframe, A, A.n - 1);
}

// After a (re)load: candles that closed WHILE disconnected are checked with alerts on; on the very
// first load nothing fires, so opening the page never re-sends old signals.
function replayArsi(symbol, timeframe, closedCandles) {
  if (!closedCandles.length) return;
  const prev = arsiEvalTs[symbol][timeframe];   // null on the very first load
  const A    = arsiSeries(closedCandles);

  if (prev !== null) {
    startAlertBatch();
    for (let i = 0; i < A.n; i++) if (A.ts[i] > prev) queueArsiSignals(symbol, timeframe, A, i);
    flushAlertBatch();
  }
  arsiEvalTs[symbol][timeframe] = A.ts[A.n - 1];
}

// ─── Candle color + KAMA(8) pullback streak detection ───────────────────────────
// Candle colour is decided purely by open vs close:
//   close > open  -> bullish
//   close < open  -> bearish
//   close === open -> no colour (doji); this resets any running streak
function classifyCandleColor(symbol, timeframe, closedCandle) {
  if (closedCandle.close > closedCandle.open) return 'bullish';
  if (closedCandle.close < closedCandle.open) return 'bearish';
  return null;
}

// `kama` defaults to the current KAMA; the history replay passes the KAMA as it was on that bar.
function classifyPullbackType(symbol, timeframe, closedCandle, kama = getMA(symbol, PULLBACK_MA_ID)) {
  const color = classifyCandleColor(symbol, timeframe, closedCandle);
  if (color === null || kama === null) return null;

  // Uptrend pullback: a red candle that still closes at/above the KAMA(8)
  if (color === 'bearish' && closedCandle.close >= kama) return 'redPullback';

  // Downtrend pullback (vice versa): a green candle that still closes at/below the KAMA(8)
  if (color === 'bullish' && closedCandle.close <= kama) return 'greenPullback';

  return null;
}

function checkKamaPullbackStreak(symbol, timeframe, closedCandle, kama) {
  if (!PULLBACK_ENABLED) return;   // pullback streak alert disabled
  const symbolName  = displayNames[symbol] || symbol;
  const granularity = timeframeMap[timeframe];
  const type        = classifyPullbackType(symbol, timeframe, closedCandle, kama);
  const state       = streakState[symbol][timeframe];

  if (type && type === state.type) {
    state.count += 1;
  } else {
    // Streak broke (pattern changed, or candle doesn't qualify) — start over.
    // (lastAlertTimestamp is kept so the cooldown still applies across streaks.)
    state.type  = type;
    state.count = type ? 1 : 0;
  }

  // Fire while the streak is at least PULLBACK_STREAK_LEN long, at most once per
  // PULLBACK_COOLDOWN_CANDLES closed candles.
  if (state.count >= PULLBACK_STREAK_LEN) {
    const candlesPassed = state.lastAlertTimestamp === null
      ? Infinity
      : (closedCandle.timestamp - state.lastAlertTimestamp) / granularity;

    if (candlesPassed >= PULLBACK_COOLDOWN_CANDLES) {
      state.lastAlertTimestamp = closedCandle.timestamp;

      const dedupKey = `${symbol}:${timeframe}:pullback`;
      const emoji    = PULLBACK_EMOJIS[type].repeat(PULLBACK_STREAK_LEN);
      queueAlert(emoji, symbolName, dedupKey,
        `${PULLBACK_STREAK_LEN} ${type === 'redPullback' ? 'red candles in an uptrend' : 'green candles in a downtrend'} still closing ${type === 'redPullback' ? 'above' : 'below'} the ${maLabel(PULLBACK_MA_ID)} (pullback)`);
    }
  }
}

// ─── Consecutive same-colour candle detection ──────────────────────────────────
// Fires once when CONSECUTIVE_CANDLE_LEN closed candles in a row are the same
// colour (all bullish or all bearish), regardless of where they sit vs the moving averages.
function checkConsecutiveCandles(symbol, timeframe, closedCandle) {
  if (!CONSECUTIVE_ENABLED) return;   // same-colour candle alert disabled

  const symbolName = displayNames[symbol] || symbol;
  const color      = classifyCandleColor(symbol, timeframe, closedCandle);
  const state      = candleRunState[symbol][timeframe];

  if (color && color === state.color) {
    state.count += 1;
  } else {
    // Run broke (colour changed, or colourless candle) — start over and unlock the alert
    state.color     = color;
    state.count     = color ? 1 : 0;
    state.alertSent = false;
  }

  if (state.count === CONSECUTIVE_CANDLE_LEN && !state.alertSent) {
    state.alertSent = true;

    const dedupKey = `${symbol}:${timeframe}:run${CONSECUTIVE_CANDLE_LEN}`;
    const emoji    = CONSECUTIVE_EMOJIS[color].repeat(CONSECUTIVE_CANDLE_LEN);
    queueAlert(emoji, symbolName, dedupKey,
      `${CONSECUTIVE_CANDLE_LEN} ${color} candles in a row`);
  }
}

// Rebuild BOTH the same-colour run and the KAMA(8) pullback streak from the API's CLOSED
// candles (what the chart shows), so the counters are correct after a start/reconnect
// instead of carrying stale state. The KAMA(8) is recomputed bar by bar for the pullback test.
// Candles that were already checked before a disconnect are replayed silently (no repeat
// alerts). Candles that closed WHILE disconnected are replayed with alerts on, so a streak
// that completed during the gap still fires once. On the very first load nothing fires.
function replayStreaks(symbol, timeframe, closedCandles) {
  const previousTs = lastClosedTs[symbol][timeframe];   // null on the very first load

  streakState[symbol][timeframe]    = { type: null, count: 0, lastAlertTimestamp: null, evaluatedCandle: null };
  candleRunState[symbol][timeframe] = { color: null, count: 0, alertSent: false };

  // Rebuild the pullback streak from history. Candles that closed while the page was disconnected
  // (newer than lastClosedTs) alert normally; everything older (and the whole first load) is muted.
  const kamaPerBar = maSeries(closedCandles.map(c => c.close), PULLBACK_MA_ID);

  startAlertBatch();
  closedCandles.forEach((c, i) => {
    replayMute = previousTs === null || c.timestamp <= previousTs;
    checkKamaPullbackStreak(symbol, timeframe, c, kamaPerBar[i]);
    checkConsecutiveCandles(symbol, timeframe, c);
  });
  replayMute = false;
  flushAlertBatch();   // one combined message for anything that fired on missed candles

  if (closedCandles.length) lastClosedTs[symbol][timeframe] = closedCandles[closedCandles.length - 1].timestamp;
}

// ─── Candle management ───────────────────────────────────────────────────────
function getCandleTimeframe(timestamp, granularity) {
  return Math.floor(timestamp / granularity) * granularity;
}

function updateCurrentCandle(symbol, price, timestamp) {
  Object.keys(timeframeMap).forEach(timeframe => {
    const granularity = timeframeMap[timeframe];
    const candleTime  = getCandleTimeframe(timestamp, granularity);

    // A late tick from an already-closed candle must never open a "new" candle:
    // that closed the live candle early and corrupted open/colour of the next one.
    const live = currentCandles[symbol][timeframe];
    if (live && candleTime < live.timestamp) return;

    if (!currentCandles[symbol][timeframe] ||
        currentCandles[symbol][timeframe].timestamp !== candleTime) {

      if (currentCandles[symbol][timeframe]) {
        const closedCandle = currentCandles[symbol][timeframe];
        historicalData[symbol][timeframe].push(closedCandle);
        if (historicalData[symbol][timeframe].length > MAX_HISTORICAL_CANDLES)
          historicalData[symbol][timeframe].shift();

        lastClosedTs[symbol][timeframe] = closedCandle.timestamp;

        const closedClose = closedCandle.close;

        // Advance the KAMAs with the closed candle's close FIRST, so every check below
        // compares against the same value a chart shows on that candle. Previously the
        // checks ran against the PREVIOUS candle's value, which caused wrong alerts.
        MA_IDS.forEach(id => {
          advanceMA(symbol, timeframe, id);
        });

        startAlertBatch();

        // EMA20 touch (candle range reaches the EMA20), checked at the close
        TOUCH_ALERT_MAS.forEach(id => checkMATouchClosed(symbol, timeframe, id, closedCandle));

        // Check for pullback candle streaks (candle colour + EMA pullback), on the closed candle
        checkKamaPullbackStreak(symbol, timeframe, closedCandle);

        // Check for consecutive same-colour candles
        checkConsecutiveCandles(symbol, timeframe, closedCandle);

        // RSI zone and RSI KAMA touches on the closed candle
        const arsi = arsiSeries(historicalData[symbol][timeframe]);
        checkArsiClosed(symbol, timeframe, arsi);

        flushAlertBatch();

        const rs = candleRunState[symbol][timeframe];

        console.log(
          `\n[${symbol}/${timeframe}] CLOSED ${new Date(closedCandle.timestamp * 1000).toISOString()} ` +
          `O:${closedCandle.open} H:${closedCandle.high} L:${closedCandle.low} C:${closedCandle.close} ` +
          `| colour:${classifyCandleColor(symbol, timeframe, closedCandle)} | run:${rs.color} x${rs.count} ` +
          MA_IDS.map(id => `| ${maLabel(id)}:${getMA(symbol, id)?.toFixed(4) ?? 'N/A'}`).join(' ') +
          ` | ARSI O:${fmt2(arsi.o[arsi.n - 1])} H:${fmt2(arsi.h[arsi.n - 1])} L:${fmt2(arsi.l[arsi.n - 1])} C:${fmt2(arsi.c[arsi.n - 1])}` +
          ` | RSI-KAMA:${fmt2(arsi.kama[arsi.n - 1])} | ARSI-EMA:${fmt2(arsi.ema[arsi.n - 1])} (${arsiTrendAt(arsi, arsi.n - 1) === null ? 'N/A' : arsiTrendAt(arsi, arsi.n - 1) ? 'bullish' : 'bearish'})` +
          ` | zones:${Object.entries(arsiZonesAt(arsi, arsi.n - 1)).filter(([, v]) => v).map(([k]) => k).join(',') || 'none'}`
        );
      }

      currentCandles[symbol][timeframe] = {
        timestamp: candleTime, open: price, high: price, low: price, close: price
      };
    } else {
      const c = currentCandles[symbol][timeframe];
      c.high  = Math.max(c.high, price);
      c.low   = Math.min(c.low,  price);
      c.close = price;
    }
  });
}

// ─── Live status (display only) ────────────────────────────────────────────────
// Previously recalculated on every tick for the browser header. On a server nobody watches that,
// so it is built on demand (heartbeat log + status page). No alerts come from here.
const lastPrice = {};

function buildStatusLine(symbol, timeframe) {
  const livePrice = lastPrice[symbol];
  if (livePrice === undefined || !historicalData[symbol][timeframe].length || !currentCandles[symbol][timeframe]) return null;

  let kamaString = '';
  MA_IDS.forEach(id => {
    const label = maLabel(id);
    const closedMA = getMA(symbol, id);
    const liveMA   = liveMAValue(symbol, timeframe, id, livePrice);
    if (closedMA === null || liveMA === null) { kamaString += `${label}:N/A `; return; }
    const distPct = (livePrice - liveMA) / liveMA * 100;
    kamaString += `${label}:${liveMA.toFixed(4)} (closed ${closedMA.toFixed(4)}) ${distPct >= 0 ? '+' : ''}${distPct.toFixed(2)}% `;
  });

  const arsiLive = arsiSeries(historicalData[symbol][timeframe].concat(currentCandles[symbol][timeframe]));
  const ai = arsiLive.n - 1;
  kamaString += `ARSI:${fmt2(arsiLive.c[ai])} RSI-KAMA:${fmt2(arsiLive.kama[ai])} EMA:${fmt2(arsiLive.ema[ai])} (${arsiTrendAt(arsiLive, ai) === null ? 'N/A' : arsiTrendAt(arsiLive, ai) ? 'bullish' : 'bearish'}) (S ${fmt2(50 - arsiLive.zones.srOut)}-${fmt2(50 - arsiLive.zones.srIns)} | R ${fmt2(50 + arsiLive.zones.srIns)}-${fmt2(50 + arsiLive.zones.srOut)} | OS<${fmt2(50 - arsiLive.zones.ins)} OB>${fmt2(50 + arsiLive.zones.ins)}) `;

  return `[${symbol}/${timeframe}] Price:${livePrice.toFixed(4)} ${kamaString}`;
}

function statusText() {
  const lines = SYMBOLS.flatMap(s => TIMEFRAMES.map(tf => buildStatusLine(s, tf))).filter(Boolean);
  return lines.length ? lines.join('\n') : 'Waiting for data…';
}

// ─── Historical candle processing ────────────────────────────────────────────
function processCandles(symbol, timeframe, candles) {
  const data = candles
    .map(c => ({ open: parseFloat(c.open), high: parseFloat(c.high),
                 low: parseFloat(c.low), close: parseFloat(c.close), timestamp: c.epoch }))
    .filter(c => isFinite(c.close) && c.close > 0)
    .sort((a, b) => a.timestamp - b.timestamp);

  if (!data.length) return;

  historicalData[symbol][timeframe] = data.slice(0, -1);

  const lastCandle = data[data.length - 1];
  currentCandles[symbol][timeframe] = {
    timestamp: lastCandle.timestamp,
    open: lastCandle.open, high: lastCandle.high,
    low: lastCandle.low,   close: lastCandle.close
  };

  replayStreaks(symbol, timeframe, historicalData[symbol][timeframe]);
  replayArsi(symbol, timeframe, historicalData[symbol][timeframe]);

  MA_IDS.forEach(id => {
    initMA(symbol, historicalData[symbol][timeframe], id);
  });

  const kamaLogDetails = MA_IDS.map(id => `${maLabel(id)}:${kamaState[symbol][id]?.toFixed(4) ?? 'N/A'}`).join(' | ');
  const arsiLoaded = arsiSeries(historicalData[symbol][timeframe]);
  console.log(
    `[${symbol}/${timeframe}] Loaded ${data.length} candles | ${kamaLogDetails} | ` +
    `ARSI:${fmt2(arsiLoaded.c[arsiLoaded.n - 1])}`
  );
}

// ─── WebSocket ───────────────────────────────────────────────────────────────
function sendMessage(msg) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}

function requestCandles(symbol, timeframe) {
  sendMessage({
    ticks_history: symbol, adjust_start_time: 1,
    count: MAX_HISTORICAL_CANDLES, end: 'latest',
    style: 'candles', granularity: timeframeMap[timeframe]
  });
}

function subscribeToTicks(symbol) {
  sendMessage({ ticks: symbol, subscribe: 1 });
}

const lastTickEpoch = {};

function handleMessage(raw) {
  let data;
  try { data = JSON.parse(raw); } catch { return; }

  if (data.error) { console.error('[WS] Error:', data.error.message); return; }

  if (data.candles) {
    const symbol = data.echo_req.ticks_history;
    const tf     = Object.keys(timeframeMap).find(k => timeframeMap[k] === data.echo_req.granularity);
    if (tf) processCandles(symbol, tf, data.candles);
  }

  if (data.tick) {
    const { symbol, quote, epoch } = data.tick;
    const price = parseFloat(quote);

    if (lastTickEpoch[symbol] === epoch) return;
    lastTickEpoch[symbol] = epoch;

    updateCurrentCandle(symbol, price, epoch);
    lastPrice[symbol] = price;
  }
}

// Keep-alive: Deriv drops idle sockets, so ping regularly. A watchdog also forces a
// reconnect if nothing (ticks or pong) has arrived for a while (silent/stale connection).
const PING_INTERVAL_MS  = 15_000;
const STALE_TIMEOUT_MS  = 45_000;
let lastMessageAt  = Date.now();
let keepAliveTimer = null;
let reconnectTimer = null;
let shuttingDown   = false;

function stopKeepAlive() {
  if (keepAliveTimer) { clearInterval(keepAliveTimer); keepAliveTimer = null; }
}

function startKeepAlive(socket) {
  stopKeepAlive();
  lastMessageAt  = Date.now();
  keepAliveTimer = setInterval(() => {
    if (socket !== ws) return;
    if (Date.now() - lastMessageAt > STALE_TIMEOUT_MS) {
      console.log('[WS] No data received - forcing reconnect');
      socket.terminate();   // close() can hang on a dead connection; terminate() fires 'close' right away
      return;
    }
    sendMessage({ ping: 1 });
  }, PING_INTERVAL_MS);
}

function scheduleReconnect() {
  if (reconnectTimer || shuttingDown) return;   // only one reconnect pending at a time
  reconnectTimer = setTimeout(() => { reconnectTimer = null; initializeWebSocket(); }, 5_000);
}

function initializeWebSocket() {
  console.log(`[WS] Connecting to ${API_URL} …`);
  const socket = new WebSocket(API_URL);
  ws = socket;

  socket.on('open', () => {
    if (socket !== ws) return;
    console.log('[WS] Connected');
    startKeepAlive(socket);
    SYMBOLS.forEach(sym => {
      TIMEFRAMES.forEach(tf => requestCandles(sym, tf));
      subscribeToTicks(sym);
    });
  });

  socket.on('message', raw => {
    if (socket !== ws) return;
    lastMessageAt = Date.now();
    handleMessage(raw.toString());
  });

  socket.on('close', () => {
    if (socket !== ws) return;
    stopKeepAlive();
    if (shuttingDown) return;
    console.log('\n[WS] Disconnected - reconnecting in 5s…');
    scheduleReconnect();
  });

  // Without an 'error' listener Node would crash on a failed connection. 'close' follows and reconnects.
  socket.on('error', err => console.error('[WS] Error:', err.message));
}

// ─── Status page + health check (Railway) ──────────────────────────────────────
const PORT = process.env.PORT || 3000;
http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  if (req.url === '/health') return res.end('ok');
  res.end(`${statusText()}\n\n--- recent log (newest first) ---\n${logBuffer.join('\n')}`);
}).listen(PORT, () => console.log(`[HTTP] Status page listening on port ${PORT}`));

// One status line per minute in the Railway logs (not stored in the status page buffer)
const STATUS_LOG_INTERVAL_MS = 60_000;
setInterval(() => _log(`[status] ${statusText()}`), STATUS_LOG_INTERVAL_MS);

// ─── Clean shutdown (Railway sends SIGTERM on redeploy/stop) ────────────────────
function shutdown(signal) {
  console.log(`[${signal}] Shutting down…`);
  shuttingDown = true;
  stopKeepAlive();
  if (reconnectTimer) clearTimeout(reconnectTimer);
  try { ws && ws.close(); } catch { /* ignore */ }
  setTimeout(() => process.exit(0), 500);
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT',  () => shutdown('SIGINT'));

if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID) {
  console.error('\n!!! TELEGRAM_BOT_TOKEN and/or TELEGRAM_CHAT_ID is not set - you will NOT get notifications.');
  console.error('!!! Add them as environment variables (Railway -> Variables).\n');
}

initializeWebSocket();
