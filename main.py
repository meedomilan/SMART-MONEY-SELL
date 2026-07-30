import asyncio
import json
import logging
import math
import os
import signal
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime
from typing import Deque, Dict, List, Optional, Tuple
from urllib.parse import quote
from zoneinfo import ZoneInfo

import aiohttp
import numpy as np
import websockets

BINANCE_REST = "https://fapi.binance.com"
BINANCE_WS = "wss://fstream.binance.com/ws"
SAUDI_TZ = ZoneInfo("Asia/Riyadh")

ALERT_INTERVALS = ("15m", "1h", "4h")
INTERNAL_INTERVALS = ("15m", "1h", "4h", "1d")
HISTORY_LIMIT = 240
MAX_STREAMS_PER_SOCKET = 850

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("ahmed-scanner")


@dataclass
class Candle:
    open_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    closed: bool = False


@dataclass
class Metrics:
    bull_score: float = 0.0
    bear_score: float = 0.0
    trend: int = 0
    buy_pct: float = 50.0
    sell_pct: float = 50.0
    vol_ratio: float = 0.0
    whale_buy: bool = False
    whale_sell: bool = False
    ice_buy: bool = False
    ice_sell: bool = False
    delta_buy: bool = False
    delta_sell: bool = False
    stop_buy: bool = False
    stop_sell: bool = False


class Config:
    def __init__(self) -> None:
        self.telegram_token = os.environ["TELEGRAM_BOT_TOKEN"].strip()
        self.telegram_chat_id = os.environ["TELEGRAM_CHAT_ID"].strip()
        self.quote_asset = os.getenv("QUOTE_ASSET", "USDT").upper()
        self.test_message = os.getenv("SEND_STARTUP_TEST", "true").lower() == "true"
        self.min_24h_quote_volume = float(os.getenv("MIN_24H_QUOTE_VOLUME", "0"))
        self.early_score = float(os.getenv("EARLY_SCORE", "58"))
        self.entry_score = float(os.getenv("ENTRY_SCORE", "70"))
        self.entry_body_atr = float(os.getenv("ENTRY_BODY_ATR", "0.35"))
        self.early_mtf_count = int(os.getenv("EARLY_MTF_COUNT", "1"))
        self.entry_mtf_count = int(os.getenv("ENTRY_MTF_COUNT", "2"))
        self.smart_min_components = int(os.getenv("SMART_MIN_COMPONENTS", "3"))
        self.smart_min_score = int(os.getenv("SMART_MIN_SCORE", "75"))
        self.cooldown_bars = int(os.getenv("SMART_COOLDOWN_BARS", "5"))
        self.bootstrap_rps = float(os.getenv("BOOTSTRAP_REQUESTS_PER_SECOND", "12"))


class Telegram:
    def __init__(self, cfg: Config, session: aiohttp.ClientSession) -> None:
        self.cfg = cfg
        self.session = session
        self.url = f"https://api.telegram.org/bot{cfg.telegram_token}/sendMessage"
        self.queue: asyncio.Queue[Tuple[str, Optional[dict]]] = asyncio.Queue(maxsize=10000)

    async def send(self, text: str, keyboard: Optional[dict] = None) -> None:
        try:
            self.queue.put_nowait((text, keyboard))
        except asyncio.QueueFull:
            log.error("Telegram queue is full; dropping alert")

    async def worker(self) -> None:
        while True:
            text, keyboard = await self.queue.get()
            payload = {
                "chat_id": self.cfg.telegram_chat_id,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            if keyboard:
                payload["reply_markup"] = json.dumps(keyboard, ensure_ascii=False)
            for attempt in range(6):
                try:
                    async with self.session.post(self.url, data=payload, timeout=20) as r:
                        body = await r.text()
                        if r.status == 200:
                            break
                        if r.status == 429:
                            try:
                                retry_after = json.loads(body).get("parameters", {}).get("retry_after", 2)
                            except Exception:
                                retry_after = 2
                            await asyncio.sleep(float(retry_after) + 0.5)
                            continue
                        log.error("Telegram HTTP %s: %s", r.status, body[:500])
                except Exception as exc:
                    log.warning("Telegram send attempt %s failed: %s", attempt + 1, exc)
                await asyncio.sleep(min(2 ** attempt, 30))
            self.queue.task_done()
            await asyncio.sleep(0.05)


class Scanner:
    def __init__(self, cfg: Config, session: aiohttp.ClientSession, telegram: Telegram) -> None:
        self.cfg = cfg
        self.session = session
        self.telegram = telegram
        self.symbols: List[str] = []
        self.candles: Dict[Tuple[str, str], Deque[Candle]] = defaultdict(lambda: deque(maxlen=HISTORY_LIMIT + 10))
        self.metrics: Dict[Tuple[str, str], Metrics] = {}
        self.seen: set[Tuple[str, str, str, int]] = set()
        self.raw_history: Dict[Tuple[str, str, str], Deque[bool]] = defaultdict(lambda: deque(maxlen=100))
        self.running = True

    async def load_symbols(self) -> None:
        async with self.session.get(f"{BINANCE_REST}/fapi/v1/exchangeInfo", timeout=30) as r:
            r.raise_for_status()
            info = await r.json()
        symbols = [
            x["symbol"] for x in info["symbols"]
            if x.get("status") == "TRADING"
            and x.get("contractType") == "PERPETUAL"
            and x.get("quoteAsset") == self.cfg.quote_asset
        ]
        if self.cfg.min_24h_quote_volume > 0:
            async with self.session.get(f"{BINANCE_REST}/fapi/v1/ticker/24hr", timeout=30) as r:
                r.raise_for_status()
                tickers = await r.json()
            allowed = {
                x["symbol"] for x in tickers
                if float(x.get("quoteVolume", 0)) >= self.cfg.min_24h_quote_volume
            }
            symbols = [s for s in symbols if s in allowed]
        self.symbols = sorted(symbols)
        log.info("Loaded %d perpetual %s futures symbols", len(self.symbols), self.cfg.quote_asset)

    async def bootstrap_one(self, symbol: str, interval: str, sem: asyncio.Semaphore) -> None:
        async with sem:
            await asyncio.sleep(1.0 / max(self.cfg.bootstrap_rps, 1.0))
            params = {"symbol": symbol, "interval": interval, "limit": HISTORY_LIMIT}
            for attempt in range(5):
                try:
                    async with self.session.get(f"{BINANCE_REST}/fapi/v1/klines", params=params, timeout=25) as r:
                        if r.status == 429:
                            await asyncio.sleep(5 + attempt * 5)
                            continue
                        r.raise_for_status()
                        rows = await r.json()
                    dq = self.candles[(symbol, interval)]
                    dq.clear()
                    now_ms = int(time.time() * 1000)
                    for x in rows:
                        dq.append(Candle(
                            open_time=int(x[0]), open=float(x[1]), high=float(x[2]), low=float(x[3]),
                            close=float(x[4]), volume=float(x[5]), closed=int(x[6]) < now_ms,
                        ))
                    self.metrics[(symbol, interval)] = self.calculate(symbol, interval)
                    return
                except Exception as exc:
                    if attempt == 4:
                        log.error("Bootstrap failed %s %s: %s", symbol, interval, exc)
                    await asyncio.sleep(1 + attempt * 2)

    async def bootstrap(self) -> None:
        sem = asyncio.Semaphore(12)
        tasks = [self.bootstrap_one(s, tf, sem) for s in self.symbols for tf in INTERNAL_INTERVALS]
        total = len(tasks)
        for i in range(0, total, 120):
            await asyncio.gather(*tasks[i:i + 120])
            log.info("Bootstrap progress %d/%d", min(i + 120, total), total)

    @staticmethod
    def ema(values: np.ndarray, length: int) -> np.ndarray:
        out = np.empty_like(values, dtype=float)
        out[:] = np.nan
        if len(values) == 0:
            return out
        alpha = 2.0 / (length + 1.0)
        out[0] = values[0]
        for i in range(1, len(values)):
            out[i] = alpha * values[i] + (1 - alpha) * out[i - 1]
        return out

    @staticmethod
    def sma(values: np.ndarray, length: int) -> np.ndarray:
        out = np.full(len(values), np.nan)
        if len(values) < length:
            return out
        c = np.cumsum(np.insert(values, 0, 0.0))
        out[length - 1:] = (c[length:] - c[:-length]) / length
        return out

    @staticmethod
    def atr(high: np.ndarray, low: np.ndarray, close: np.ndarray, length: int = 14) -> np.ndarray:
        prev_close = np.concatenate(([close[0]], close[:-1]))
        tr = np.maximum(high - low, np.maximum(np.abs(high - prev_close), np.abs(low - prev_close)))
        # Pine ta.atr uses RMA.
        out = np.full(len(tr), np.nan)
        if len(tr) < length:
            return out
        out[length - 1] = np.mean(tr[:length])
        alpha = 1.0 / length
        for i in range(length, len(tr)):
            out[i] = alpha * tr[i] + (1 - alpha) * out[i - 1]
        return out

    @staticmethod
    def rsi(close: np.ndarray, length: int = 14) -> np.ndarray:
        out = np.full(len(close), np.nan)
        if len(close) <= length:
            return out
        d = np.diff(close, prepend=close[0])
        gain = np.maximum(d, 0)
        loss = np.maximum(-d, 0)
        avg_g = np.mean(gain[1:length + 1])
        avg_l = np.mean(loss[1:length + 1])
        out[length] = 100 if avg_l == 0 else 100 - 100 / (1 + avg_g / avg_l)
        for i in range(length + 1, len(close)):
            avg_g = (avg_g * (length - 1) + gain[i]) / length
            avg_l = (avg_l * (length - 1) + loss[i]) / length
            out[i] = 100 if avg_l == 0 else 100 - 100 / (1 + avg_g / avg_l)
        return out

    def fresh(self, symbol: str, tf: str, name: str, condition: bool) -> bool:
        hist = self.raw_history[(symbol, tf, name)]
        recent = any(list(hist)[-self.cfg.cooldown_bars:]) if self.cfg.cooldown_bars > 0 else False
        result = condition and not recent
        hist.append(condition)
        return result

    def calculate(self, symbol: str, tf: str) -> Metrics:
        rows = list(self.candles[(symbol, tf)])
        if len(rows) < 60:
            return Metrics()
        o = np.array([x.open for x in rows], dtype=float)
        h = np.array([x.high for x in rows], dtype=float)
        l = np.array([x.low for x in rows], dtype=float)
        c = np.array([x.close for x in rows], dtype=float)
        v = np.array([x.volume for x in rows], dtype=float)
        rng = np.maximum(h - l, np.maximum(c * 1e-10, 1e-12))
        close_pos = np.clip((c - l) / rng, 0, 1)
        buy_pct = close_pos[-1] * 100
        sell_pct = 100 - buy_pct

        ma25 = self.ema(c, 25)
        ma50 = self.ema(c, 50)
        ma200 = self.ema(c, 200)
        macd = self.ema(c, 12) - self.ema(c, 26)
        macd_sig = self.ema(macd, 9)
        hist = macd - macd_sig
        atr = self.atr(h, l, c, 14)
        vol_avg = self.sma(v, 20)
        av = atr[-1] if np.isfinite(atr[-1]) and atr[-1] > 0 else rng[-1]
        vv = vol_avg[-1] if np.isfinite(vol_avg[-1]) and vol_avg[-1] > 0 else max(v[-1], 1)
        vol_ratio = v[-1] / vv
        body_ratio = abs(c[-1] - o[-1]) / av if av > 0 else 0
        prev_high = np.max(h[-11:-1])
        prev_low = np.min(l[-11:-1])
        bull_breakout = c[-1] > prev_high and c[-1] > o[-1]
        bear_breakout = c[-1] < prev_low and c[-1] < o[-1]

        bull = 0.0
        bull += 8 if c[-1] > o[-1] else 0
        bull += 7 if close_pos[-1] >= .75 else 4 if close_pos[-1] >= .60 else 0
        bull += 13 if vol_ratio >= 2 else 10 if vol_ratio >= 1.5 else 5 if vol_ratio >= 1.2 else 0
        bull += 10 if body_ratio >= 1 else 7 if body_ratio >= .6 else 0
        bull += 8 if macd[-1] > macd_sig[-1] else 0
        bull += 7 if hist[-1] > 0 else 0
        bull += 5 if hist[-1] > hist[-2] else 0
        bull += 5 if c[-1] > ma25[-1] else 0
        bull += 6 if c[-1] > ma50[-1] else 0
        bull += 7 if c[-1] > ma200[-1] else 0
        bull += 4 if ma25[-1] > ma50[-1] else 0
        bull += 5 if ma50[-1] > ma200[-1] else 0
        bull += 8 if buy_pct >= 70 else 5 if buy_pct >= 60 else 3 if buy_pct >= 55 else 0
        bull += 7 if bull_breakout else 0

        bear = 0.0
        bear += 8 if c[-1] < o[-1] else 0
        bear += 7 if close_pos[-1] <= .25 else 4 if close_pos[-1] <= .40 else 0
        bear += 13 if vol_ratio >= 2 else 10 if vol_ratio >= 1.5 else 5 if vol_ratio >= 1.2 else 0
        bear += 10 if body_ratio >= 1 else 7 if body_ratio >= .6 else 0
        bear += 8 if macd[-1] < macd_sig[-1] else 0
        bear += 7 if hist[-1] < 0 else 0
        bear += 5 if hist[-1] < hist[-2] else 0
        bear += 5 if c[-1] < ma25[-1] else 0
        bear += 6 if c[-1] < ma50[-1] else 0
        bear += 7 if c[-1] < ma200[-1] else 0
        bear += 4 if ma25[-1] < ma50[-1] else 0
        bear += 5 if ma50[-1] < ma200[-1] else 0
        bear += 8 if sell_pct >= 70 else 5 if sell_pct >= 60 else 3 if sell_pct >= 55 else 0
        bear += 7 if bear_breakout else 0

        r = self.rsi(c, 14)[-1]
        trend = 1 if c[-1] > ma25[-1] > ma50[-1] and r >= 52 else -1 if c[-1] < ma25[-1] < ma50[-1] and r <= 48 else 0

        lower_wick_ratio = (min(o[-1], c[-1]) - l[-1]) / rng[-1]
        upper_wick_ratio = (h[-1] - max(o[-1], c[-1])) / rng[-1]
        whale_buy = vol_ratio >= 1.8 and rng[-1] <= av * 1.05 and lower_wick_ratio >= .30 and close_pos[-1] >= .55
        whale_sell = vol_ratio >= 1.8 and rng[-1] <= av * 1.05 and upper_wick_ratio >= .30 and close_pos[-1] <= .45

        support = np.min(l[-21:-1])
        resistance = np.max(h[-21:-1])
        buy_tests = np.sum(np.abs(l[-20:] - support) <= av * .18)
        sell_tests = np.sum(np.abs(h[-20:] - resistance) <= av * .18)
        ice_buy = buy_tests >= 2 and l[-1] <= support + av * .18 and c[-1] > support and lower_wick_ratio > .25 and vol_ratio >= 1.35
        ice_sell = sell_tests >= 2 and h[-1] >= resistance - av * .18 and c[-1] < resistance and upper_wick_ratio > .25 and vol_ratio >= 1.35

        delta = ((c - l) - (h - c)) / rng * v
        delta_base = self.sma(np.abs(delta), 14)[-1]
        delta_buy = bool(np.isfinite(delta_base) and delta[-1] > delta_base * 2 and vol_ratio >= 1.15 and close_pos[-1] >= .60)
        delta_sell = bool(np.isfinite(delta_base) and delta[-1] < -delta_base * 2 and vol_ratio >= 1.15 and close_pos[-1] <= .40)

        stop_prev_low = np.min(l[-13:-1])
        stop_prev_high = np.max(h[-13:-1])
        stop_buy = l[-1] < stop_prev_low and c[-1] > stop_prev_low and lower_wick_ratio >= .30
        stop_sell = h[-1] > stop_prev_high and c[-1] < stop_prev_high and upper_wick_ratio >= .30

        return Metrics(
            bull_score=min(100, bull), bear_score=min(100, bear), trend=trend,
            buy_pct=buy_pct, sell_pct=sell_pct, vol_ratio=vol_ratio,
            whale_buy=whale_buy, whale_sell=whale_sell, ice_buy=ice_buy, ice_sell=ice_sell,
            delta_buy=delta_buy, delta_sell=delta_sell, stop_buy=stop_buy, stop_sell=stop_sell,
        )

    def recent_component(self, symbol: str, tf: str, name: str, current: bool, window: int = 5) -> bool:
        hist = self.raw_history[(symbol, tf, f"component:{name}")]
        hist.append(current)
        return any(list(hist)[-window - 1:])

    async def evaluate(self, symbol: str, tf: str, candle: Candle) -> None:
        if tf not in ALERT_INTERVALS:
            return
        m = self.metrics[(symbol, tf)]
        # Internal multi-timeframe agreement from 15m, 1h, 4h and 1d.
        all_m = [self.metrics.get((symbol, x), Metrics()) for x in INTERNAL_INTERVALS]
        bull_count = sum(x.bull_score >= 58 and x.bull_score > x.bear_score for x in all_m)
        bear_count = sum(x.bear_score >= 58 and x.bear_score > x.bull_score for x in all_m)

        rows = self.candles[(symbol, tf)]
        if not rows:
            return
        last = rows[-1]
        arr_h = np.array([x.high for x in rows], dtype=float)
        arr_l = np.array([x.low for x in rows], dtype=float)
        arr_c = np.array([x.close for x in rows], dtype=float)
        atr = self.atr(arr_h, arr_l, arr_c, 14)[-1]
        body_ratio = abs(last.close - last.open) / atr if np.isfinite(atr) and atr > 0 else 0
        close_pos = (last.close - last.low) / max(last.high - last.low, last.close * 1e-10, 1e-12)

        early_buy = m.bull_score >= self.cfg.early_score and m.bull_score > m.bear_score and bull_count >= self.cfg.early_mtf_count
        early_sell = m.bear_score >= self.cfg.early_score and m.bear_score > m.bull_score and bear_count >= self.cfg.early_mtf_count
        entry_buy = m.bull_score >= self.cfg.entry_score and m.bull_score > m.bear_score and bull_count >= self.cfg.entry_mtf_count and last.close > last.open and close_pos >= .65 and body_ratio >= self.cfg.entry_body_atr
        entry_sell = m.bear_score >= self.cfg.entry_score and m.bear_score > m.bull_score and bear_count >= self.cfg.entry_mtf_count and last.close < last.open and close_pos <= .35 and body_ratio >= self.cfg.entry_body_atr

        # Smart Money components: Whale + Iceberg + Delta + Stop Hunt + pressure.
        wb = self.recent_component(symbol, tf, "wb", m.whale_buy)
        ws = self.recent_component(symbol, tf, "ws", m.whale_sell)
        ib = self.recent_component(symbol, tf, "ib", m.ice_buy)
        iss = self.recent_component(symbol, tf, "is", m.ice_sell)
        db = self.recent_component(symbol, tf, "db", m.delta_buy)
        ds = self.recent_component(symbol, tf, "ds", m.delta_sell)
        sb = self.recent_component(symbol, tf, "sb", m.stop_buy)
        ss = self.recent_component(symbol, tf, "ss", m.stop_sell)
        bull_components = int(wb) + int(ib) + int(db) + int(sb) + int(m.buy_pct >= 58)
        bear_components = int(ws) + int(iss) + int(ds) + int(ss) + int(m.sell_pct >= 58)
        mtf_bull = sum(x.trend == 1 for x in [self.metrics.get((symbol, "1h"), Metrics()), self.metrics.get((symbol, "4h"), Metrics()), self.metrics.get((symbol, "1d"), Metrics())])
        mtf_bear = sum(x.trend == -1 for x in [self.metrics.get((symbol, "1h"), Metrics()), self.metrics.get((symbol, "4h"), Metrics()), self.metrics.get((symbol, "1d"), Metrics())])
        smart_buy_score = min(100, bull_components * 16 + mtf_bull * 5 + (5 if m.vol_ratio >= 1.5 else 0))
        smart_sell_score = min(100, bear_components * 16 + mtf_bear * 5 + (5 if m.vol_ratio >= 1.5 else 0))
        smart_buy = bull_components >= self.cfg.smart_min_components and smart_buy_score >= self.cfg.smart_min_score and mtf_bull >= 2
        smart_sell = bear_components >= self.cfg.smart_min_components and smart_sell_score >= self.cfg.smart_min_score and mtf_bear >= 2

        candidates = [
            ("ENTRY_BUY", entry_buy, "🟢 <b>دخول الآن — شراء</b>", m.bull_score, None),
            ("ENTRY_SELL", entry_sell, "🔴 <b>دخول الآن — بيع</b>", m.bear_score, None),
            ("READY_BUY", early_buy, "🟡 <b>استعداد شراء</b>", m.bull_score, "⚠️ انتظر دخول الآن"),
            ("READY_SELL", early_sell, "🟠 <b>استعداد بيع</b>", m.bear_score, "⚠️ انتظر دخول الآن"),
            ("DELTA_BUY", m.delta_buy, "⚡ <b>DELTA BUY</b>", None, "تدفق الأوامر تحوّل إلى الشراء"),
            ("DELTA_SELL", m.delta_sell, "⚡ <b>DELTA SELL</b>", None, "تدفق الأوامر تحوّل إلى البيع"),
            ("SMART_BUY", smart_buy, "🚀 <b>SMART MONEY BUY — أول ظهور</b>", smart_buy_score, f"المكونات: {bull_components}/5"),
            ("SMART_SELL", smart_sell, "🚀 <b>SMART MONEY SELL — أول ظهور</b>", smart_sell_score, f"المكونات: {bear_components}/5"),
        ]
        for name, condition, title, score, note in candidates:
            key = (symbol, tf, name, candle.open_time)
            if condition and key not in self.seen:
                self.seen.add(key)
                await self.emit(symbol, tf, last.close, candle.open_time, title, score, note)

        # Bound memory: keep only recent candle keys.
        if len(self.seen) > 200000:
            cutoff = int(time.time() * 1000) - 8 * 24 * 3600 * 1000
            self.seen = {x for x in self.seen if x[3] >= cutoff}

    async def emit(self, symbol: str, tf: str, price: float, open_time: int, title: str, score: Optional[float], note: Optional[str]) -> None:
        dt = datetime.now(SAUDI_TZ).strftime("%d-%m-%Y %H:%M:%S")
        tag = f"#{symbol}.P"
        tv_symbol = quote(f"BINANCE:{symbol}.P", safe="")
        tv_url = f"https://www.tradingview.com/chart/?symbol={tv_symbol}&interval={self.tv_interval(tf)}"
        lines = [
            title,
            "",
            f"💰 العملة: <b>{tag}</b>",
            f"⏰ الفريم: <b>{tf}</b>",
            f"💵 السعر: <code>{self.fmt_price(price)}</code>",
        ]
        if score is not None:
            lines.append(f"📊 القوة: <b>{score:.0f}%</b>")
        if note:
            lines.append(f"📌 {note}")
        lines += [f"🕒 {dt} (السعودية)", "", "🔗 افتح الشارت من الزر بالأسفل"]
        keyboard = {"inline_keyboard": [[{"text": "📈 TradingView", "url": tv_url}]]}
        await self.telegram.send("\n".join(lines), keyboard)
        log.info("Alert %s %s %s @ %s", title.replace("<b>", "").replace("</b>", ""), symbol, tf, price)

    @staticmethod
    def fmt_price(p: float) -> str:
        if p >= 1000:
            return f"{p:.2f}"
        if p >= 1:
            return f"{p:.5f}".rstrip("0").rstrip(".")
        return f"{p:.10f}".rstrip("0").rstrip(".")

    @staticmethod
    def tv_interval(tf: str) -> str:
        return {"15m": "15", "1h": "60", "4h": "240", "1d": "D"}[tf]

    async def handle_message(self, raw: str) -> None:
        msg = json.loads(raw)
        if msg.get("e") != "kline":
            return
        k = msg["k"]
        symbol, tf = msg["s"], k["i"]
        if tf not in INTERNAL_INTERVALS:
            return
        candle = Candle(
            open_time=int(k["t"]), open=float(k["o"]), high=float(k["h"]),
            low=float(k["l"]), close=float(k["c"]), volume=float(k["v"]), closed=bool(k["x"]),
        )
        dq = self.candles[(symbol, tf)]
        if dq and dq[-1].open_time == candle.open_time:
            dq[-1] = candle
        else:
            dq.append(candle)
        self.metrics[(symbol, tf)] = self.calculate(symbol, tf)
        await self.evaluate(symbol, tf, candle)

    async def socket_worker(self, stream_names: List[str], worker_id: int) -> None:
        while self.running:
            try:
                async with websockets.connect(BINANCE_WS, ping_interval=150, ping_timeout=20, close_timeout=10, max_queue=5000) as ws:
                    for i in range(0, len(stream_names), 100):
                        payload = {"method": "SUBSCRIBE", "params": stream_names[i:i + 100], "id": worker_id * 1000 + i}
                        await ws.send(json.dumps(payload))
                        await asyncio.sleep(0.35)
                    log.info("WebSocket worker %d subscribed to %d streams", worker_id, len(stream_names))
                    async for raw in ws:
                        await self.handle_message(raw)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("WebSocket worker %d disconnected: %s; reconnecting", worker_id, exc)
                await asyncio.sleep(3)

    async def run(self) -> None:
        await self.load_symbols()
        await self.bootstrap()
        streams = [f"{s.lower()}@kline_{tf}" for s in self.symbols for tf in INTERNAL_INTERVALS]
        chunks = [streams[i:i + MAX_STREAMS_PER_SOCKET] for i in range(0, len(streams), MAX_STREAMS_PER_SOCKET)]
        log.info("Starting %d WebSocket workers for %d streams", len(chunks), len(streams))
        await asyncio.gather(*(self.socket_worker(chunk, i + 1) for i, chunk in enumerate(chunks)))


async def main() -> None:
    cfg = Config()
    timeout = aiohttp.ClientTimeout(total=30)
    connector = aiohttp.TCPConnector(limit=80, ttl_dns_cache=300)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        telegram = Telegram(cfg, session)
        scanner = Scanner(cfg, session, telegram)
        tg_task = asyncio.create_task(telegram.worker())
        if cfg.test_message:
            await telegram.send(
                "✅ <b>Ahmed Futures Scanner بدأ العمل</b>\n\n"
                "الفريمات: 15m • 1h • 4h\n"
                "التنبيهات: دخول الآن • استعداد • Delta • Smart Money\n"
                "🕒 التوقيت: السعودية"
            )
        try:
            await scanner.run()
        finally:
            tg_task.cancel()
            await asyncio.gather(tg_task, return_exceptions=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
