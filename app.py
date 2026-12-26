import json
import os
import re
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from flask import Flask, jsonify, request, send_from_directory
import requests

app = Flask(__name__, static_folder="static", static_url_path="")

DATA_DIR = os.environ.get("DATA_DIR", ".")
os.makedirs(DATA_DIR, exist_ok=True)
DB_PATH = os.path.join(DATA_DIR, "stock_cache.db")

DEFAULT_WATCHLIST = [
    {"symbol": "NVDA", "name": "엔비디아", "market": "US"},
    {"symbol": "AAPL", "name": "애플", "market": "US"},
    {"symbol": "MSFT", "name": "마이크로소프트", "market": "US"},
    {"symbol": "GOOGL", "name": "알파벳 A", "market": "US"},
    {"symbol": "TSLA", "name": "테슬라", "market": "US"},
    {"symbol": "QQQ", "name": "인베스코 QQQ", "market": "US"},
    {"symbol": "SPY", "name": "SPDR S&P 500", "market": "US"},
    {"symbol": "005930.KS", "name": "삼성전자", "market": "KR"},
    {"symbol": "000660.KS", "name": "SK하이닉스", "market": "KR"},
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
}
CACHE_TTL_SEC = 900   # 15 minutes for 6mo daily OHLCV bars
QUOTE_TTL_SEC = 5     # 5 seconds for Naver real-time quotes
SENT_TTL_SEC = 900    # 15 minutes for VIX / CNN Fear & Greed
EARN_TTL_SEC = 86400  # 24 hours for earnings date

KNOWN_ETFS = {
    "QQQ", "SPY", "VOO", "IVV", "VTI", "DIA", "IWM", "TQQQ", "SQQQ", "QLD",
    "SOXL", "SOXS", "GLD", "SLV", "TLT", "SHV", "SGOV", "SCHD", "JEPI", "JEPQ",
    "ARKK", "VEA", "VWO", "EEM", "BND", "HYG", "LQD", "XLF", "XLK", "XLE",
    "XLV", "XLY", "XLI", "XLC", "XLP", "XLU", "XLB", "XLRE",
}

CNN_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.cnn.com/markets/fear-and-greed",
    "Origin": "https://www.cnn.com",
    "Sec-Fetch-Site": "same-site",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Dest": "empty",
}

FG_RATING_KO = {
    "extreme fear": "극단적 공포",
    "fear": "공포",
    "neutral": "중립",
    "greed": "탐욕",
    "extreme greed": "극단적 탐욕",
}

NAVER_US_MAP = {
    "NVDA": "NVDA.O",
    "AAPL": "AAPL.O",
    "MSFT": "MSFT.O",
    "TSLA": "TSLA.O",
    "QQQ": "QQQ.O",
    "AMZN": "AMZN.O",
    "GOOGL": "GOOGL.O",
    "META": "META.O",
    "AMD": "AMD.O",
    "SPY": "SPY",
}


import threading
_DB_INIT_LOCK = threading.Lock()
_DB_INITED = False


def get_db():
    global _DB_INITED
    conn = sqlite3.connect(DB_PATH, timeout=20, check_same_thread=False)
    conn.execute("PRAGMA busy_timeout=20000")
    if not _DB_INITED:
        with _DB_INIT_LOCK:
            if not _DB_INITED:
                try:
                    conn.execute("PRAGMA journal_mode=WAL")
                except Exception:
                    pass
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS quote_cache (
                        symbol TEXT PRIMARY KEY,
                        range_key TEXT,
                        fetched_at INTEGER,
                        payload TEXT
                    )
                    """
                )
                conn.commit()
                _DB_INITED = True
    return conn


def calc_sma(values, period):
    out = [None] * len(values)
    if len(values) < period:
        return out
    running = 0.0
    for i, v in enumerate(values):
        running += v
        if i >= period:
            running -= values[i - period]
        if i >= period - 1:
            out[i] = round(running / period, 4)
    return out


def calc_rsi(closes, period=14):
    out = [None] * len(closes)
    if len(closes) <= period:
        return out
    gains = 0.0
    losses = 0.0
    for i in range(1, period + 1):
        diff = closes[i] - closes[i - 1]
        if diff >= 0:
            gains += diff
        else:
            losses -= diff
    avg_gain = gains / period
    avg_loss = losses / period
    if avg_loss == 0:
        out[period] = 100.0
    else:
        rs = avg_gain / avg_loss
        out[period] = round(100.0 - (100.0 / (1.0 + rs)), 2)

    for i in range(period + 1, len(closes)):
        diff = closes[i] - closes[i - 1]
        gain = diff if diff > 0 else 0.0
        loss = -diff if diff < 0 else 0.0
        avg_gain = (avg_gain * (period - 1) + gain) / period
        avg_loss = (avg_loss * (period - 1) + loss) / period
        if avg_loss == 0:
            out[i] = 100.0
        else:
            rs = avg_gain / avg_loss
            out[i] = round(100.0 - (100.0 / (1.0 + rs)), 2)
    return out


def calc_cci(highs, lows, closes, period=20):
    out = [None] * len(closes)
    if len(closes) < period:
        return out
    tps = [(highs[i] + lows[i] + closes[i]) / 3.0 for i in range(len(closes))]
    for i in range(period - 1, len(tps)):
        window = tps[i - period + 1 : i + 1]
        sma = sum(window) / period
        md = sum(abs(x - sma) for x in window) / period
        if md == 0:
            out[i] = 0.0
        else:
            out[i] = round((tps[i] - sma) / (0.015 * md), 2)
    return out


def evaluate_signals(closes, ma5, ma20, ma60, rsi, cci, rsi_low=30, rsi_high=70, cci_low=-100, cci_high=100):
    last_idx = len(closes) - 1
    score = 0
    reasons = []

    # 1. MA5 / MA20 cross & alignment
    m5_cur, m20_cur = ma5[last_idx], ma20[last_idx]
    m5_prev = ma5[last_idx - 1] if last_idx > 0 else None
    m20_prev = ma20[last_idx - 1] if last_idx > 0 else None
    ma_label = "데이터 부족"
    ma_cross_recent = None

    # Check crosses in last 5 trading days
    for k in range(max(1, last_idx - 4), last_idx + 1):
        if ma5[k] is not None and ma20[k] is not None and ma5[k - 1] is not None and ma20[k - 1] is not None:
            if ma5[k - 1] <= ma20[k - 1] and ma5[k] > ma20[k]:
                ma_cross_recent = "golden_5_20"
            elif ma5[k - 1] >= ma20[k - 1] and ma5[k] < ma20[k]:
                ma_cross_recent = "dead_5_20"

    if m5_cur is not None and m20_cur is not None:
        if ma_cross_recent == "golden_5_20":
            score += 2
            ma_label = "골든크로스"
            reasons.append({"key": "MA5/20", "state": "buy", "delta": "+2", "text": "최근 5일 내 MA5가 MA20을 상향 돌파(골든크로스)"})
        elif ma_cross_recent == "dead_5_20":
            score -= 2
            ma_label = "데드크로스"
            reasons.append({"key": "MA5/20", "state": "sell", "delta": "-2", "text": "최근 5일 내 MA5가 MA20을 하향 돌파(데드크로스)"})
        elif m5_cur > m20_cur:
            score += 1
            ma_label = "단기 상향"
            reasons.append({"key": "MA5/20", "state": "buy", "delta": "+1", "text": "MA5가 MA20 위에서 상승 추세 유지"})
        else:
            score -= 1
            ma_label = "단기 하향"
            reasons.append({"key": "MA5/20", "state": "sell", "delta": "-1", "text": "MA5가 MA20 아래에서 약세 흐름"})

    # 2. MA20 / MA60 mid-term trend
    m60_cur = ma60[last_idx]
    if m20_cur is not None and m60_cur is not None:
        if m20_cur > m60_cur:
            score += 1
            reasons.append({"key": "MA20/60", "state": "buy", "delta": "+1", "text": "중기 정배열(MA20 > MA60)"})
        else:
            score -= 1
            reasons.append({"key": "MA20/60", "state": "sell", "delta": "-1", "text": "중기 역배열(MA20 < MA60)"})

    # 3. RSI(14)
    rsi_cur = rsi[last_idx]
    if rsi_cur is not None:
        if rsi_cur <= rsi_low:
            score += 2
            reasons.append({"key": "RSI(14)", "state": "buy", "delta": "+2", "text": f"RSI {rsi_cur:.1f} — 과매도 구간({rsi_low} 이하) 매수 참고"})
        elif rsi_cur >= rsi_high:
            score -= 2
            reasons.append({"key": "RSI(14)", "state": "sell", "delta": "-2", "text": f"RSI {rsi_cur:.1f} — 과매수 구간({rsi_high} 이상) 매도 참고"})
        elif rsi_cur <= rsi_low + 10:
            score += 1
            reasons.append({"key": "RSI(14)", "state": "buy", "delta": "+1", "text": f"RSI {rsi_cur:.1f} — 과매도 근접 구간"})
        elif rsi_cur >= rsi_high - 10:
            score -= 1
            reasons.append({"key": "RSI(14)", "state": "sell", "delta": "-1", "text": f"RSI {rsi_cur:.1f} — 과매수 근접 구간"})
        else:
            reasons.append({"key": "RSI(14)", "state": "neutral", "delta": "0", "text": f"RSI {rsi_cur:.1f} — 중립 구간"})

    # 4. CCI(20)
    cci_cur = cci[last_idx]
    if cci_cur is not None:
        if cci_cur <= cci_low:
            score += 2
            reasons.append({"key": "CCI(20)", "state": "buy", "delta": "+2", "text": f"CCI {cci_cur:.1f} — 과매도 구간({cci_low} 이하) 반등 주목"})
        elif cci_cur >= cci_high:
            score -= 2
            reasons.append({"key": "CCI(20)", "state": "sell", "delta": "-2", "text": f"CCI {cci_cur:.1f} — 과매수 구간(+{cci_high} 이상) 과열 주의"})
        else:
            reasons.append({"key": "CCI(20)", "state": "neutral", "delta": "0", "text": f"CCI {cci_cur:.1f} — 중립 구간"})

    if score >= 3:
        signal, label = "buy", "매수 참고"
    elif score >= 1:
        signal, label = "buy_soft", "분할 매수"
    elif score <= -3:
        signal, label = "sell", "매도 참고"
    elif score <= -1:
        signal, label = "sell_soft", "분할 매도"
    else:
        signal, label = "neutral", "중립·관망"

    return {
        "score": score,
        "signal": signal,
        "label": label,
        "ma_label": ma_label,
        "ma_cross": ma_cross_recent,
        "reasons": reasons,
    }


def resample_weekly(bars):
    weeks = {}
    order = []
    for b in bars:
        dt = datetime.strptime(b["date"], "%Y-%m-%d")
        iso = dt.isocalendar()
        wk = (iso[0], iso[1])
        if wk not in weeks:
            weeks[wk] = {
                "date": b["date"],
                "open": b["open"],
                "high": b["high"],
                "low": b["low"],
                "close": b["close"],
                "volume": b["volume"],
            }
            order.append(wk)
        else:
            cur = weeks[wk]
            cur["high"] = max(cur["high"], b["high"])
            cur["low"] = min(cur["low"], b["low"])
            cur["close"] = b["close"]
            cur["volume"] += b["volume"]
            cur["date"] = b["date"]
    return [weeks[k] for k in order]


def fetch_naver_chart(symbol, interval="1d", force=False):
    now = int(time.time())
    is_weekly = interval == "1wk"
    is_monthly = interval == "1mo"
    cache_key = f"nc2|{symbol}|{interval}"
    stale = None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ?",
                (cache_key,),
            ).fetchone()
            if row:
                stale = json.loads(row[1])
                if not force and (now - row[0]) < CACHE_TTL_SEC:
                    return stale
    except Exception:
        pass

    end_dt = datetime.now(timezone.utc) + timedelta(days=1)
    lookback = 1800 if is_monthly else (1100 if is_weekly else 420)
    start_dt = end_dt - timedelta(days=lookback)
    s_str = start_dt.strftime("%Y%m%d0000")
    e_str = end_dt.strftime("%Y%m%d0000")

    rows = None
    if symbol.endswith((".KS", ".KQ")):
        code = symbol.split(".")[0]
        try:
            r = requests.get(
                f"https://api.stock.naver.com/chart/domestic/item/{code}/day?startDateTime={s_str}&endDateTime={e_str}",
                headers=HEADERS,
                timeout=7,
            )
            if r.status_code == 200 and isinstance(r.json(), list) and len(r.json()) >= 2:
                rows = r.json()
        except Exception:
            pass
    else:
        candidates = [NAVER_US_MAP[symbol]] if symbol in NAVER_US_MAP else []
        for suf in (".O", "", ".N", ".K"):
            cand = f"{symbol}{suf}"
            if cand not in candidates:
                candidates.append(cand)
        for cand in candidates:
            try:
                r = requests.get(
                    f"https://api.stock.naver.com/chart/foreign/item/{cand}/day?startDateTime={s_str}&endDateTime={e_str}",
                    headers=HEADERS,
                    timeout=7,
                )
                if r.status_code == 200 and isinstance(r.json(), list) and len(r.json()) >= 2:
                    rows = r.json()
                    break
            except Exception:
                continue

    if not rows:
        if stale is not None:
            return stale
        return None

    bars = []
    for item in rows:
        d = str(item.get("localDate") or "")
        if len(d) != 8:
            continue
        c = item.get("closePrice")
        o = item.get("openPrice")
        h = item.get("highPrice")
        l = item.get("lowPrice")
        if c is None or o is None or h is None or l is None:
            continue
        bars.append(
            {
                "date": f"{d[:4]}-{d[4:6]}-{d[6:8]}",
                "open": round(float(o), 4),
                "high": round(float(h), 4),
                "low": round(float(l), 4),
                "close": round(float(c), 4),
                "volume": int(item.get("accumulatedTradingVolume") or 0),
            }
        )

    if len(bars) < 2:
        return stale

    if is_weekly:
        bars = resample_weekly(bars)
        if len(bars) < 2:
            return stale
    elif is_monthly:
        bars = resample_monthly(bars)
        if len(bars) < 2:
            return stale

    c_list = [b["close"] for b in bars]
    h_list = [b["high"] for b in bars]
    l_list = [b["low"] for b in bars]
    ma5 = calc_sma(c_list, 5)
    ma20 = calc_sma(c_list, 20)
    ma60 = calc_sma(c_list, 60)
    ma100 = calc_sma(c_list, 100)
    bb_upper, bb_mid, bb_lower = calc_bollinger_bands(c_list, 20, 2.0)
    rsi = calc_rsi(c_list, 14)
    cci = calc_cci(h_list, l_list, c_list, 20)

    weekly_rsi = None
    if not is_weekly and not is_monthly:
        w_bars = resample_weekly(bars)
        w_closes = [b["close"] for b in w_bars]
        if len(w_closes) > 15:
            w_r = calc_rsi(w_closes, 14)
            weekly_rsi = round(float(w_r[-1]), 1) if w_r and w_r[-1] is not None else None
    else:
        weekly_rsi = round(float(rsi[-1]), 1) if rsi and rsi[-1] is not None else None

    spark = [round(float(x), 2) for x in c_list[-20:]]

    peak = -1.0
    mdd_pct = 0.0
    for x in c_list:
        if x > peak:
            peak = x
        if peak > 0:
            dd = (x - peak) / peak * 100.0
            if dd < mdd_pct:
                mdd_pct = dd
    dd_now = ((c_list[-1] - peak) / peak * 100.0) if peak > 0 else 0.0

    price = c_list[-1]
    prev_close = c_list[-2]
    chg = price - prev_close
    chg_pct = (chg / prev_close * 100.0) if prev_close else 0.0

    keep = min(260 if not (is_weekly or is_monthly) else 120, len(bars))
    start = len(bars) - keep
    bars_kept = bars[start:]
    bb_up_kept = bb_upper[start:]
    bb_lo_kept = bb_lower[start:]
    rsi_kept = rsi[start:]
    markers = compute_signal_markers(bars_kept, rsi_kept, bb_lo_kept, bb_up_kept)

    payload = {
        "symbol": symbol,
        "shortName": symbol,
        "currency": "KRW" if symbol.endswith((".KS", ".KQ")) else "USD",
        "market": "KR" if symbol.endswith((".KS", ".KQ")) else "US",
        "price": round(float(price), 2),
        "change": round(float(chg), 2),
        "changePct": round(float(chg_pct), 2),
        "marketState": "",
        "interval": interval,
        "asOfDate": bars[-1]["date"],
        "source": "NAVER",
        "bars": bars_kept,
        "ma5": ma5[start:],
        "ma20": ma20[start:],
        "ma60": ma60[start:],
        "ma100": ma100[start:],
        "bbUpper": bb_up_kept,
        "bbLower": bb_lo_kept,
        "signalMarkers": markers,
        "rsi": rsi_kept,
        "cci": cci[start:],
        "weeklyRsi": weekly_rsi,
        "spark": spark,
        "mddPct": round(float(mdd_pct), 1),
        "drawdownPct": round(float(dd_now), 1),
        "highPrice": round(float(peak), 2) if peak > 0 else None,
        "mddFrom": bars[0]["date"],
        "latest": {
            "ma5": ma5[-1],
            "ma20": ma20[-1],
            "ma60": ma60[-1],
            "ma100": ma100[-1],
            "rsi": rsi[-1],
            "cci": cci[-1],
        },
        "eval": evaluate_signals(c_list, ma5, ma20, ma60, rsi, cci),
    }

    try:
        with get_db() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                (cache_key, "6mo", now, json.dumps(payload)),
            )
    except Exception:
        pass
    return payload


def fetch_chart(symbol, interval="1d", force=False):
    naver = fetch_naver_chart(symbol, interval=interval, force=force)
    if naver is not None:
        return naver
    rng = "2y" if interval == "1wk" else "6mo"
    data = fetch_yahoo_chart(symbol, rng, force=force)
    if interval == "1wk" and data and data.get("bars"):
        wbars = resample_weekly(data["bars"])
        if len(wbars) >= 2:
            c_list = [b["close"] for b in wbars]
            h_list = [b["high"] for b in wbars]
            l_list = [b["low"] for b in wbars]
            data["bars"] = wbars
            data["ma5"] = calc_sma(c_list, 5)
            data["ma20"] = calc_sma(c_list, 20)
            data["ma60"] = calc_sma(c_list, 60)
            data["rsi"] = calc_rsi(c_list, 14)
            data["cci"] = calc_cci(h_list, l_list, c_list, 20)
            data["interval"] = "1wk"
            data["eval"] = evaluate_signals(c_list, data["ma5"], data["ma20"], data["ma60"], data["rsi"], data["cci"])
    return data


def fetch_yahoo_chart(symbol, range_key="6mo", force=False):
    now = int(time.time())
    cache_key = f"{symbol}|{range_key}"
    stale_payload = None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ?",
                (cache_key,),
            ).fetchone()
            if row:
                stale_payload = json.loads(row[1])
                if not force and (now - row[0]) < CACHE_TTL_SEC:
                    return stale_payload
    except Exception:
        pass

    data = None
    last_err = None
    for host in ("query2.finance.yahoo.com", "query1.finance.yahoo.com"):
        try:
            url = f"https://{host}/v8/finance/chart/{symbol}?range={range_key}&interval=1d&includePrePost=true"
            resp = requests.get(url, headers=HEADERS, timeout=7)
            if resp.status_code == 200:
                data = resp.json()
                break
            last_err = f"HTTP {resp.status_code}"
        except Exception as e:
            last_err = str(e)

    if data is None:
        if stale_payload is not None:
            return stale_payload
        raise ValueError(last_err or "Fetch failed")
    result = data.get("chart", {}).get("result")
    if not result:
        raise ValueError("No chart result")

    item = result[0]
    meta = item.get("meta", {})
    timestamps = item.get("timestamp") or []
    quote = (item.get("indicators", {}).get("quote") or [{}])[0]
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    volumes = quote.get("volume") or []

    bars = []
    for i, ts in enumerate(timestamps):
        c = closes[i] if i < len(closes) else None
        h = highs[i] if i < len(highs) else None
        l = lows[i] if i < len(lows) else None
        o = opens[i] if i < len(opens) else None
        v = volumes[i] if i < len(volumes) else 0
        if c is None or h is None or l is None or o is None:
            continue
        dt = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
        bars.append(
            {
                "date": dt,
                "open": round(o, 4),
                "high": round(h, 4),
                "low": round(l, 4),
                "close": round(c, 4),
                "volume": int(v or 0),
            }
        )

    if len(bars) < 2:
        raise ValueError("Insufficient bars")

    c_list = [b["close"] for b in bars]
    h_list = [b["high"] for b in bars]
    l_list = [b["low"] for b in bars]
    ma5 = calc_sma(c_list, 5)
    ma20 = calc_sma(c_list, 20)
    ma60 = calc_sma(c_list, 60)
    rsi = calc_rsi(c_list, 14)
    cci = calc_cci(h_list, l_list, c_list, 20)

    price = meta.get("regularMarketPrice") or c_list[-1]
    market_time = meta.get("regularMarketTime")
    market_state = meta.get("marketState") or ""
    prev_close = meta.get("chartPreviousClose") or c_list[-2]
    # Use previous trading bar close for accurate daily change
    day_prev = c_list[-2] if len(c_list) >= 2 else prev_close
    chg = price - day_prev
    chg_pct = (chg / day_prev * 100.0) if day_prev else 0.0

    # Keep last 90 bars for chart rendering
    keep = min(90, len(bars))
    start = len(bars) - keep

    payload = {
        "symbol": symbol,
        "shortName": meta.get("shortName") or meta.get("longName") or symbol,
        "currency": meta.get("currency") or ("KRW" if symbol.endswith((".KS", ".KQ")) else "USD"),
        "market": "KR" if symbol.endswith((".KS", ".KQ")) else "US",
        "price": round(float(price), 2),
        "change": round(float(chg), 2),
        "changePct": round(float(chg_pct), 2),
        "marketTime": market_time,
        "marketState": market_state,
        "asOfDate": bars[-1]["date"],
        "bars": bars[start:],
        "ma5": ma5[start:],
        "ma20": ma20[start:],
        "ma60": ma60[start:],
        "rsi": rsi[start:],
        "cci": cci[start:],
        "latest": {
            "ma5": ma5[-1],
            "ma20": ma20[-1],
            "ma60": ma60[-1],
            "rsi": rsi[-1],
            "cci": cci[-1],
        },
        "eval": evaluate_signals(c_list, ma5, ma20, ma60, rsi, cci),
    }

    try:
        with get_db() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                (cache_key, range_key, now, json.dumps(payload)),
            )
    except Exception:
        pass

    return payload


def fetch_naver_realtime(symbol):
    now = int(time.time())
    rt_key = f"rt|{symbol}"
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ?",
                (rt_key,),
            ).fetchone()
            if row and (now - row[0]) < QUOTE_TTL_SEC:
                return json.loads(row[1])
    except Exception:
        pass

    result = None
    if symbol.endswith((".KS", ".KQ")):
        code = symbol.split(".")[0]
        try:
            r = requests.get(
                f"https://polling.finance.naver.com/api/realtime/domestic/stock/{code}",
                headers=HEADERS,
                timeout=5,
            )
            if r.status_code == 200:
                datas = r.json().get("datas") or []
                if datas:
                    d = datas[0]
                    raw_p = str(d.get("closePrice") or "").replace(",", "")
                    raw_c = str(d.get("compareToPreviousClosePrice") or "0").replace(",", "")
                    raw_r = str(d.get("fluctuationsRatio") or "0").replace(",", "")
                    if raw_p:
                        result = {
                            "price": float(raw_p),
                            "change": float(raw_c),
                            "changePct": float(raw_r),
                            "marketState": d.get("marketStatus") or "",
                            "localTradedAt": d.get("localTradedAt") or "",
                            "source": "NAVER_RT",
                        }
        except Exception:
            pass
    else:
        candidates = [NAVER_US_MAP[symbol]] if symbol in NAVER_US_MAP else []
        for suf in (".O", "", ".N", ".K"):
            cand = f"{symbol}{suf}"
            if cand not in candidates:
                candidates.append(cand)
        for cand in candidates:
            try:
                r = requests.get(
                    f"https://api.stock.naver.com/stock/{cand}/basic",
                    headers=HEADERS,
                    timeout=5,
                )
                if r.status_code == 200:
                    d = r.json()
                    raw_p = str(d.get("closePrice") or "").replace(",", "")
                    raw_c = str(d.get("compareToPreviousClosePrice") or "0").replace(",", "")
                    raw_r = str(d.get("fluctuationsRatio") or "0").replace(",", "")
                    if raw_p:
                        result = {
                            "price": float(raw_p),
                            "change": float(raw_c),
                            "changePct": float(raw_r),
                            "marketState": d.get("marketStatus") or "",
                            "localTradedAt": d.get("localTradedAt") or "",
                            "source": "NAVER_RT",
                        }
                        break
            except Exception:
                continue

    if result:
        try:
            with get_db() as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                    (rt_key, "rt", now, json.dumps(result)),
                )
        except Exception:
            pass
    return result


def resample_monthly(bars):
    buckets = {}
    order = []
    for b in bars:
        key = b["date"][:7]
        if key not in buckets:
            buckets[key] = dict(b)
            order.append(key)
        else:
            cur = buckets[key]
            cur["date"] = b["date"]
            cur["high"] = max(cur["high"], b["high"])
            cur["low"] = min(cur["low"], b["low"])
            cur["close"] = b["close"]
            cur["volume"] += b.get("volume", 0)
    return [buckets[k] for k in order]


def calc_bollinger_bands(closes, period=20, k=2.0):
    upper = [None] * len(closes)
    mid = [None] * len(closes)
    lower = [None] * len(closes)
    if len(closes) < period:
        return upper, mid, lower
    for i in range(period - 1, len(closes)):
        w = closes[i - period + 1 : i + 1]
        m = sum(w) / period
        sd = (sum((x - m) ** 2 for x in w) / period) ** 0.5
        mid[i] = round(m, 4)
        upper[i] = round(m + k * sd, 4)
        lower[i] = round(m - k * sd, 4)
    return upper, mid, lower


def compute_signal_markers(bars, rsi_list, bb_lower, bb_upper):
    markers = []
    last_buy = -999
    last_sell = -999
    for i, b in enumerate(bars):
        r = rsi_list[i] if i < len(rsi_list) else None
        lo = bb_lower[i] if i < len(bb_lower) else None
        hi = bb_upper[i] if i < len(bb_upper) else None
        c = b["close"]
        if r is not None and (r <= 32 or (lo is not None and c <= lo and r <= 38)):
            if i - last_buy >= 7:
                markers.append({"idx": i, "date": b["date"], "price": round(c, 2), "kind": "buy", "label": "매수(패닉)"})
                last_buy = i
        elif r is not None and (r >= 68 or (hi is not None and c >= hi and r >= 62)):
            if i - last_sell >= 7:
                markers.append({"idx": i, "date": b["date"], "price": round(c, 2), "kind": "sell", "label": "매도(과열)"})
                last_sell = i
    return markers


def calc_bollinger_pct_b(closes, period=20, k=2.0):
    if len(closes) < period:
        return None
    w = closes[-period:]
    m = sum(w) / period
    var = sum((x - m) ** 2 for x in w) / period
    sd = var ** 0.5
    upper = m + k * sd
    lower = m - k * sd
    span = upper - lower
    if span == 0:
        return 50.0
    return round((closes[-1] - lower) / span * 100.0, 1)


def calc_stochastic_k(highs, lows, closes, period=14, smooth=3):
    if len(closes) < period + smooth - 1:
        return None
    raw = []
    for i in range(period - 1, len(closes)):
        hh = max(highs[i - period + 1 : i + 1])
        ll = min(lows[i - period + 1 : i + 1])
        span = hh - ll
        raw.append(50.0 if span == 0 else (closes[i] - ll) / span * 100.0)
    return round(sum(raw[-smooth:]) / smooth, 1)


def calc_atr(highs, lows, closes, period=14):
    if len(closes) < period + 1:
        return None
    trs = []
    for i in range(1, len(closes)):
        trs.append(max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
        ))
    return round(sum(trs[-period:]) / period, 4)


def compute_timing_pack(bars, price, latest, ev, drawdown_pct=None, macro=None):
    if not bars or len(bars) < 20 or not price or price <= 0:
        return None
    c_list = [b["close"] for b in bars]
    h_list = [b["high"] for b in bars]
    l_list = [b["low"] for b in bars]

    ma5 = latest.get("ma5")
    ma20 = latest.get("ma20")
    ma60 = latest.get("ma60")
    ma100_list = calc_sma(c_list, 100)
    ma100 = ma100_list[-1] if ma100_list else None
    above_ma100 = (price >= ma100) if ma100 else None
    vs_ma100_pct = round((price - ma100) / ma100 * 100.0, 1) if ma100 else None

    bb_pct = calc_bollinger_pct_b(c_list, 20, 2.0)
    stoch_k = calc_stochastic_k(h_list, l_list, c_list, 14, 3)
    atr = calc_atr(h_list, l_list, c_list, 14) or round(price * 0.025, 4)
    atr_pct = round(atr / price * 100.0, 1)
    rsi_val = latest.get("rsi")
    cci_val = latest.get("cci")

    # 1. Price Safety Guardrails 4
    low60 = min(l_list[-60:]) if len(l_list) >= 60 else min(l_list)
    high20 = max(h_list[-20:])
    if above_ma100 is False:
        entry1 = max(low60, price - 1.5 * atr)
    else:
        entry1 = max(ma20 or price * 0.96, price - 1.0 * atr)
    if entry1 >= price * 0.995:
        entry1 = price * 0.95
    entry1 = round(entry1, 2)
    support2 = round(entry1 * 0.90, 2)
    stop_loss = round(min(entry1 - 1.5 * atr, support2 * 0.98), 2)
    target1 = round(max(ma60 or entry1 * 1.12, entry1 + 2.0 * atr), 2)
    breakout = round(max(high20, ma100 or high20), 2)
    risk = max(entry1 - stop_loss, entry1 * 0.01)
    reward = max(target1 - entry1, 0.0)
    rr = round(reward / risk, 1)
    risk_now = max(price - stop_loss, price * 0.01)
    reward_now = max(target1 - price, 0.0)
    rr_now = round(reward_now / risk_now, 1)
    if atr_pct >= 4.0:
        max_weight = "≤10%"
    elif atr_pct >= 2.8:
        max_weight = "≤15%"
    elif atr_pct >= 2.0:
        max_weight = "≤20%"
    else:
        max_weight = "≤25%"

    # 2. Buy / Sell 4-Condition Checklist
    buy_conds = [
        {"key": "볼린저 %B", "rule": "≤ 2", "val": bb_pct, "met": bb_pct is not None and bb_pct <= 2},
        {"key": "스토캐스틱", "rule": "≤ 15", "val": stoch_k, "met": stoch_k is not None and stoch_k <= 15},
        {"key": "CCI", "rule": "≤ -130", "val": cci_val, "met": cci_val is not None and cci_val <= -130},
        {"key": "RSI", "rule": "≤ 28", "val": rsi_val, "met": rsi_val is not None and rsi_val <= 28},
    ]
    sell_conds = [
        {"key": "볼린저 %B", "rule": "≥ 96", "val": bb_pct, "met": bb_pct is not None and bb_pct >= 96},
        {"key": "스토캐스틱", "rule": "≥ 88", "val": stoch_k, "met": stoch_k is not None and stoch_k >= 88},
        {"key": "CCI", "rule": "≥ +140", "val": cci_val, "met": cci_val is not None and cci_val >= 140},
        {"key": "RSI", "rule": "≥ 75", "val": rsi_val, "met": rsi_val is not None and rsi_val >= 75},
    ]
    buy_met = sum(1 for c in buy_conds if c["met"])
    sell_met = sum(1 for c in sell_conds if c["met"])

    # 3. 4-Perspective Scorecard
    def _verdict(sc):
        return "매수" if sc >= 62 else ("회피" if sc <= 38 else "대기")

    t_score = 50
    if ma5 and ma20:
        t_score += 12 if ma5 > ma20 else -12
    if ma20 and ma60:
        t_score += 14 if ma20 > ma60 else -14
    if ma100:
        t_score += 14 if price >= ma100 else -14
    t_score = max(5, min(95, int(round(t_score))))

    mr_score = 50
    if rsi_val is not None:
        if rsi_val <= 30: mr_score += 22
        elif rsi_val <= 40: mr_score += 10
        elif rsi_val >= 70: mr_score -= 22
        elif rsi_val >= 60: mr_score -= 10
    if bb_pct is not None:
        if bb_pct <= 10: mr_score += 15
        elif bb_pct >= 90: mr_score -= 15
    if stoch_k is not None:
        if stoch_k <= 20: mr_score += 10
        elif stoch_k >= 80: mr_score -= 10
    mr_score = max(5, min(95, int(round(mr_score))))

    mom20 = (price / c_list[-20] - 1.0) * 100.0 if len(c_list) >= 20 and c_list[-20] else 0.0
    avg60 = sum(c_list[-60:]) / min(len(c_list), 60)
    pa_score = 50
    pa_score += 12 if mom20 > 3 else (-12 if mom20 < -3 else 0)
    pa_score += 10 if price >= avg60 else -10
    if drawdown_pct is not None:
        pa_score += 8 if drawdown_pct >= -10 else (-10 if drawdown_pct <= -25 else 0)
    pa_score = max(5, min(95, int(round(pa_score))))

    mc_score = 50
    if macro:
        esc_cnt = macro.get("escapeCount") or 0
        if esc_cnt >= 3: mc_score = 32
        elif esc_cnt == 2: mc_score = 45
        elif esc_cnt == 1: mc_score = 60
        else: mc_score = 72
    if above_ma100 is False:
        mc_score = max(15, mc_score - 8)
    elif above_ma100 is True:
        mc_score = min(90, mc_score + 6)

    perspectives = [
        {"name": "추세 추종", "score": t_score, "verdict": _verdict(t_score)},
        {"name": "평균 회귀·역발상", "score": mr_score, "verdict": _verdict(mr_score)},
        {"name": "수급·가격행동", "score": pa_score, "verdict": _verdict(pa_score)},
        {"name": "매크로·리스크", "score": mc_score, "verdict": _verdict(mc_score)},
    ]
    avg_sc = int(round(sum(p["score"] for p in perspectives) / 4.0))
    v_counts = {}
    for p in perspectives:
        v_counts[p["verdict"]] = v_counts.get(p["verdict"], 0) + 1
    top_v, top_c = max(v_counts.items(), key=lambda kv: kv[1])
    agree_pct = int(round(top_c / 4.0 * 100))

    return {
        "ma100": round(ma100, 2) if ma100 else None,
        "vsMa100Pct": vs_ma100_pct,
        "aboveMa100": above_ma100,
        "avg60": round(avg60, 2),
        "entry1": entry1,
        "entry1Pct": round((entry1 - price) / price * 100.0, 1),
        "support2": support2,
        "stopLoss": stop_loss,
        "stopLossPct": round((stop_loss - price) / price * 100.0, 1),
        "target1": target1,
        "target1Pct": round((target1 - entry1) / entry1 * 100.0, 1),
        "breakout": breakout,
        "breakoutPct": round((breakout - price) / price * 100.0, 1),
        "rr": rr,
        "rrNow": rr_now,
        "atr": round(atr, 2),
        "atrPct": atr_pct,
        "maxWeight": max_weight,
        "buyConds": buy_conds,
        "sellConds": sell_conds,
        "buyMet": buy_met,
        "sellMet": sell_met,
        "perspectives": perspectives,
        "avgScore": avg_sc,
        "consensus": top_v,
        "consensusCount": top_c,
        "agreementPct": agree_pct,
    }


def overlay_realtime(payload, macro=None):
    rt = fetch_naver_realtime(payload["symbol"])
    if not rt:
        out = dict(payload)
        out["timing"] = compute_timing_pack(out.get("bars", []), out.get("price"), out.get("latest", {}), out.get("eval", {}), out.get("drawdownPct"), macro)
        return out
    out = dict(payload)
    out["price"] = round(float(rt["price"]), 2)
    out["change"] = round(float(rt["change"]), 2)
    out["changePct"] = round(float(rt["changePct"]), 2)
    out["marketState"] = rt.get("marketState") or out.get("marketState", "")
    out["localTradedAt"] = rt.get("localTradedAt") or ""
    out["source"] = rt.get("source") or "NAVER_RT"

    # Re-evaluate signal using the live price as the latest close
    bars = [dict(b) for b in out.get("bars", [])]
    if bars:
        bars[-1]["close"] = out["price"]
        if out["price"] > bars[-1]["high"]:
            bars[-1]["high"] = out["price"]
        if out["price"] < bars[-1]["low"]:
            bars[-1]["low"] = out["price"]
        c_list = [b["close"] for b in bars]
        h_list = [b["high"] for b in bars]
        l_list = [b["low"] for b in bars]
        ma5 = calc_sma(c_list, 5)
        ma20 = calc_sma(c_list, 20)
        ma60 = calc_sma(c_list, 60)
        rsi = calc_rsi(c_list, 14)
        cci = calc_cci(h_list, l_list, c_list, 20)
        out["bars"] = bars
        out["ma5"] = ma5
        out["ma20"] = ma20
        out["ma60"] = ma60
        out["rsi"] = rsi
        out["cci"] = cci
        out["latest"] = {
            "ma5": ma5[-1],
            "ma20": ma20[-1],
            "ma60": ma60[-1],
            "rsi": rsi[-1],
            "cci": cci[-1],
        }
        out["eval"] = evaluate_signals(c_list, ma5, ma20, ma60, rsi, cci)
        out["timing"] = compute_timing_pack(bars, out["price"], out["latest"], out["eval"], out.get("drawdownPct"), macro)
    return out


def summarize(data, name_override=None):
    return {
        "symbol": data["symbol"],
        "name": name_override or data.get("shortName") or data["symbol"],
        "market": data["market"],
        "currency": data["currency"],
        "price": data["price"],
        "change": data["change"],
        "changePct": data["changePct"],
        "marketTime": data.get("marketTime"),
        "marketState": data.get("marketState", ""),
        "localTradedAt": data.get("localTradedAt", ""),
        "source": data.get("source", "YAHOO"),
        "asOfDate": data["asOfDate"],
        "weeklyRsi": data.get("weeklyRsi"),
        "spark": data.get("spark", []),
        "mddPct": data.get("mddPct"),
        "drawdownPct": data.get("drawdownPct"),
        "highPrice": data.get("highPrice"),
        "mddFrom": data.get("mddFrom"),
        "latest": data["latest"],
        "eval": data["eval"],
        "timing": {
            "buyMet": data["timing"]["buyMet"],
            "sellMet": data["timing"]["sellMet"],
            "aboveMa100": data["timing"]["aboveMa100"],
            "vsMa100Pct": data["timing"]["vsMa100Pct"],
            "consensus": data["timing"]["consensus"],
            "avgScore": data["timing"]["avgScore"],
        } if data.get("timing") else None,
    }


def load_watchlist_from_state():
    state_file = os.environ.get("STATE_FILE")
    if not state_file or not os.path.exists(state_file):
        return DEFAULT_WATCHLIST
    try:
        with open(state_file, "r", encoding="utf-8") as f:
            state = json.load(f)
    except Exception:
        return DEFAULT_WATCHLIST

    items = {}
    for item in DEFAULT_WATCHLIST:
        items[item["symbol"]] = dict(item)

    for k, v in state.items():
        if not k.startswith("sym:"):
            continue
        sym = k[4:].strip().upper()
        try:
            obj = json.loads(v) if isinstance(v, str) else v
        except Exception:
            continue
        if isinstance(obj, dict) and obj.get("deleted"):
            items.pop(sym, None)
        elif isinstance(obj, dict):
            items[sym] = {
                "symbol": sym,
                "name": obj.get("name") or sym,
                "market": obj.get("market") or ("KR" if sym.endswith((".KS", ".KQ")) else "US"),
            }
    return list(items.values())[:16]


INDICES = [
    {"id": "SPX", "name": "S&P 500", "naver": ".INX", "unit": ""},
    {"id": "NDX", "name": "나스닥", "naver": ".IXIC", "unit": ""},
    {"id": "DJI", "name": "다우존스", "naver": ".DJI", "unit": ""},
    {"id": "DXY", "name": "달러 인덱스", "cnbc": ".DXY", "yahoo": "DX-Y.NYB", "unit": ""},
    {"id": "WTI", "name": "WTI 유가", "cnbc": "@CL.1", "unit": "$"},
    {"id": "US2Y", "name": "미국채 2년", "cnbc": "US2Y", "unit": "%"},
    {"id": "US10Y", "name": "미국채 10년", "cnbc": "US10Y", "unit": "%"},
    {"id": "US30Y", "name": "미국채 30년", "cnbc": "US30Y", "unit": "%"},
]


def _parse_num_safe(val, default=0.0):
    s = str(val or "").replace(",", "").replace("%", "").replace("+", "").strip()
    if not s or s.upper() in ("UNCH", "N/A", "-", "--"):
        return default
    try:
        return float(s)
    except Exception:
        return default


def _fetch_one_index(idx, now, force=False):
    ck = f"idx|{idx['id']}"
    stale = None
    ttl = 10
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ?",
                (ck,),
            ).fetchone()
            if row:
                stale = json.loads(row[1])
                if not force and (now - row[0]) < ttl:
                    return stale
    except Exception:
        pass

    item = None
    if "naver" in idx:
        try:
            r = requests.get(
                f"https://api.stock.naver.com/index/{idx['naver']}/basic",
                headers=HEADERS,
                timeout=5,
            )
            if r.status_code == 200:
                d = r.json()
                p_str = str(d.get("closePrice") or "").replace(",", "")
                c_str = str(d.get("compareToPreviousClosePrice") or "0").replace(",", "")
                pct_str = str(d.get("fluctuationsRatio") or "0").replace(",", "")
                if p_str:
                    item = {
                        "id": idx["id"],
                        "name": idx["name"],
                        "unit": idx.get("unit", ""),
                        "price": _parse_num_safe(p_str),
                        "change": _parse_num_safe(c_str),
                        "changePct": _parse_num_safe(pct_str),
                        "marketState": d.get("marketStatus") or "",
                    }
        except Exception:
            pass
    if item is None and "cnbc" in idx:
        try:
            r = requests.get(
                f"https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol?symbols={idx['cnbc']}&requestMethod=itv&noform=1&partnerId=2&fund=1&exthrs=1&output=json&events=1",
                headers=HEADERS,
                timeout=5,
            )
            if r.status_code == 200:
                qlist = (r.json().get("FormattedQuoteResult") or {}).get("FormattedQuote") or []
                if qlist:
                    q = qlist[0]
                    last_s = str(q.get("last") or "").replace(",", "").replace("%", "").strip()
                    if last_s and last_s.upper() != "UNCH":
                        st = "OPEN" if q.get("curmktstatus") in ("REG_MKT", "PRE_MKT", "POST_MKT") else "CLOSE"
                        item = {
                            "id": idx["id"],
                            "name": idx["name"],
                            "unit": idx.get("unit", ""),
                            "price": round(_parse_num_safe(last_s), 3),
                            "change": round(_parse_num_safe(q.get("change")), 3),
                            "changePct": round(_parse_num_safe(q.get("change_pct")), 2),
                            "marketState": st,
                        }
        except Exception:
            pass
    if item is None and "yahoo" in idx:
        for host in ("query2.finance.yahoo.com", "query1.finance.yahoo.com"):
            try:
                r = requests.get(
                    f"https://{host}/v8/finance/chart/{idx['yahoo']}?range=5d&interval=1d",
                    headers=HEADERS,
                    timeout=5,
                )
                if r.status_code == 200:
                    res = r.json().get("chart", {}).get("result") or []
                    if res:
                        meta = res[0].get("meta", {})
                        closes = [c for c in (res[0].get("indicators", {}).get("quote") or [{}])[0].get("close", []) if c is not None]
                        price = float(meta.get("regularMarketPrice") or (closes[-1] if closes else 0))
                        prev = float(closes[-2]) if len(closes) >= 2 else float(meta.get("chartPreviousClose") or price)
                        chg = price - prev
                        pct = (chg / prev * 100.0) if prev else 0.0
                        item = {
                            "id": idx["id"],
                            "name": idx["name"],
                            "unit": idx.get("unit", ""),
                            "price": round(price, 3),
                            "change": round(chg, 3),
                            "changePct": round(pct, 2),
                            "marketState": meta.get("marketState") or "",
                        }
                        break
            except Exception:
                continue

    if item:
        try:
            with get_db() as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                    (ck, "idx", now, json.dumps(item)),
                )
        except Exception:
            pass
        return item
    if stale:
        return stale
    return {"id": idx["id"], "name": idx["name"], "error": True}


def fetch_indices(force=False):
    now = int(time.time())
    with ThreadPoolExecutor(max_workers=8) as ex:
        return list(ex.map(lambda x: _fetch_one_index(x, now, force), INDICES))


def _vix_level(val):
    if val >= 30:
        return "공포"
    if val >= 20:
        return "주의"
    return "안정"


def fetch_vix_sentiment(force=False):
    now = int(time.time())
    ck = "__SENT:VIX"
    stale = None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ? AND range_key = ?",
                (ck, "sent"),
            ).fetchone()
        if row:
            stale = json.loads(row[1])
            if not force and (now - row[0]) < SENT_TTL_SEC:
                return stale
    except Exception:
        pass

    try:
        end_dt = datetime.now(timezone.utc) + timedelta(days=1)
        start_dt = end_dt - timedelta(days=65)
        url = (
            "https://api.stock.naver.com/chart/foreign/index/.VIX/day"
            f"?startDateTime={start_dt.strftime('%Y%m%d0000')}&endDateTime={end_dt.strftime('%Y%m%d0000')}"
        )
        r = requests.get(url, headers=HEADERS, timeout=6)
        if r.status_code == 200:
            rows = r.json()
            valid = [x for x in rows if isinstance(x, dict) and x.get("closePrice") is not None]
            if valid:
                latest = valid[-1]
                cur = float(latest["closePrice"])
                prev_d = float(valid[-2]["closePrice"]) if len(valid) >= 2 else cur
                prev_w = float(valid[-6]["closePrice"]) if len(valid) >= 6 else float(valid[0]["closePrice"])
                prev_m = float(valid[-22]["closePrice"]) if len(valid) >= 22 else float(valid[0]["closePrice"])
                chg = round(cur - prev_d, 2)
                pct = round((chg / prev_d * 100.0), 2) if prev_d else 0.0
                dstr = str(latest.get("localDate") or "")
                as_of = f"{dstr[:4]}-{dstr[4:6]}-{dstr[6:8]}" if len(dstr) == 8 else dstr
                item = {
                    "price": round(cur, 2),
                    "change": chg,
                    "changePct": pct,
                    "prevDay": round(prev_d, 2),
                    "prevWeek": round(prev_w, 2),
                    "prevMonth": round(prev_m, 2),
                    "asOfDate": as_of,
                    "level": _vix_level(cur),
                }
                try:
                    with get_db() as conn:
                        conn.execute(
                            "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                            (ck, "sent", now, json.dumps(item)),
                        )
                except Exception:
                    pass
                return item
    except Exception:
        pass
    return stale


def fetch_cnn_fear_greed(force=False):
    now = int(time.time())
    ck = "__SENT:FG"
    stale = None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ? AND range_key = ?",
                (ck, "sent"),
            ).fetchone()
        if row:
            stale = json.loads(row[1])
            if not force and (now - row[0]) < SENT_TTL_SEC:
                return stale
    except Exception:
        pass

    try:
        since_d = (datetime.now(timezone.utc) - timedelta(days=40)).strftime("%Y-%m-%d")
        r = requests.get(
            f"https://production.dataviz.cnn.io/index/fearandgreed/graphdata/{since_d}",
            headers=CNN_HEADERS,
            timeout=6,
        )
        if r.status_code == 200:
            fg = r.json().get("fear_and_greed") or {}
            score = fg.get("score")
            if score is not None:
                rating = str(fg.get("rating") or "neutral").lower()
                item = {
                    "score": round(float(score), 2),
                    "scoreInt": int(round(float(score))),
                    "rating": rating,
                    "ratingKo": FG_RATING_KO.get(rating, "중립"),
                    "prevDay": round(float(fg.get("previous_close") or score), 1),
                    "prevWeek": round(float(fg.get("previous_1_week") or score), 1),
                    "prevMonth": round(float(fg.get("previous_1_month") or score), 1),
                    "timestamp": fg.get("timestamp") or "",
                }
                try:
                    with get_db() as conn:
                        conn.execute(
                            "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                            (ck, "sent", now, json.dumps(item)),
                        )
                except Exception:
                    pass
                return item
    except Exception:
        pass
    return stale


def fetch_us10y_sentiment(force=False):
    now = int(time.time())
    ck = "__SENT:US10Y"
    stale = None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ? AND range_key = ?",
                (ck, "sent"),
            ).fetchone()
        if row:
            stale = json.loads(row[1])
            if not force and (now - row[0]) < SENT_TTL_SEC:
                return stale
    except Exception:
        pass

    try:
        r = requests.get(
            "https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol?symbols=US10Y&requestMethod=itv&output=json",
            headers=HEADERS,
            timeout=5,
        )
        if r.status_code == 200:
            qlist = (r.json().get("FormattedQuoteResult") or {}).get("FormattedQuote") or []
            if qlist:
                q = qlist[0]
                last_s = str(q.get("last") or "").replace("%", "").replace(",", "").strip()
                if last_s:
                    val = round(float(last_s), 3)
                    level = "5%대 · 긴축 압박" if val >= 5.0 else ("긴축 압박" if val >= 4.5 else "보통")
                    item = {"price": val, "level": level}
                    try:
                        with get_db() as conn:
                            conn.execute(
                                "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                                (ck, "sent", now, json.dumps(item)),
                            )
                    except Exception:
                        pass
                    return item
    except Exception:
        pass
    return stale


def _build_macro_frame(vix, us10y, indices=None, qqq_below_100=None):
    dxy_val = None
    if indices:
        for idx in indices:
            if idx.get("id") == "DXY" and idx.get("price") is not None:
                dxy_val = float(idx["price"])
    esc_reasons = []
    rec_reasons = []
    if dxy_val is not None:
        if dxy_val >= 106: esc_reasons.append(f"DXY {dxy_val:.2f}≥106")
        else: rec_reasons.append(f"DXY {dxy_val:.2f}<106")
    if us10y and us10y.get("price") is not None:
        y = float(us10y["price"])
        if y >= 4.5: esc_reasons.append(f"미10년물 {y:.3f}%≥4.5%")
        else: rec_reasons.append(f"미10년물 {y:.3f}%<4.5%")
    if vix and vix.get("price") is not None:
        v = float(vix["price"])
        if v >= 20: esc_reasons.append(f"VIX {v:.2f}≥20")
        else: rec_reasons.append(f"VIX {v:.2f}<20")
    if qqq_below_100 is True:
        esc_reasons.append("QQQ 100일선 하회")
    elif qqq_below_100 is False:
        rec_reasons.append("QQQ 100일선 상회")
    esc_cnt = len(esc_reasons)
    rec_cnt = len([r for r in rec_reasons if not r.startswith("DXY")])
    if esc_cnt >= 3:
        regime = "강력 방어 · 현금 확대"
        guide = "현금 50% 이상 · 신규 비중 30% 이하"
    elif esc_cnt == 2:
        regime = "주의 · 분할 접근"
        guide = "현금 30% 유지 · 지지선 확인 후 분할"
    else:
        regime = "공격 가능 · 추세 추종"
        guide = "리스크 양호 · 원칙대로 분할 대응"
    return {
        "escapeCount": esc_cnt,
        "escapeTotal": 4,
        "escapeReasons": esc_reasons,
        "recoverCount": rec_cnt,
        "recoverTotal": 3,
        "recoverReasons": [r for r in rec_reasons if not r.startswith("DXY")],
        "regime": regime,
        "guide": guide,
        "dxy": dxy_val,
    }


def fetch_btc_sentiment(force=False):
    now = int(time.time())
    ck = "__SENT:BTC"
    stale = None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ? AND range_key = ?",
                (ck, "sent"),
            ).fetchone()
        if row:
            stale = json.loads(row[1])
            if not force and (now - row[0]) < SENT_TTL_SEC:
                return stale
    except Exception:
        pass

    usd_p = None
    krw_p = None
    try:
        r = requests.get("https://api.coinbase.com/v2/prices/BTC-USD/spot", headers=HEADERS, timeout=5)
        if r.status_code == 200:
            usd_p = float((r.json().get("data") or {}).get("amount"))
    except Exception:
        pass
    try:
        r = requests.get("https://api.upbit.com/v1/ticker?markets=KRW-BTC", headers=HEADERS, timeout=5)
        if r.status_code == 200:
            arr = r.json()
            if isinstance(arr, list) and arr:
                krw_p = float(arr[0].get("trade_price"))
    except Exception:
        pass

    if usd_p or krw_p:
        fx = round(krw_p / usd_p, 1) if (usd_p and krw_p) else None
        if usd_p is None and krw_p:
            usd_p = round(krw_p / 1350.0, 2)
        level = "위험선호 양호" if usd_p >= 45000 else ("중립 구간" if usd_p >= 30000 else "위험회피 주의")
        item = {
            "usd": round(usd_p, 0),
            "krw": round(krw_p, 0) if krw_p else None,
            "fx": fx,
            "level": level,
        }
        try:
            with get_db() as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                    (ck, "sent", now, json.dumps(item)),
                )
        except Exception:
            pass
        return item
    return stale


def _fg_grade(sc):
    if sc <= 24: return "극단적 공포"
    if sc <= 44: return "공포"
    if sc <= 55: return "중립"
    if sc <= 74: return "탐욕"
    return "극단적 탐욕"


def _clamp100(x):
    return max(0.0, min(100.0, float(x)))


def _score_6axis_at(closes, idx):
    if idx < 20:
        return 50, {}
    c = closes[idx]
    # 1. Momentum (20d return)
    ret20 = (c / closes[idx - 20] - 1.0) * 100.0
    m_sc = _clamp100(50.0 + ret20 * 4.5)
    # 2. Downside volatility (20d stdev inverted)
    rets = [(closes[k] / closes[k - 1] - 1.0) * 100.0 for k in range(idx - 19, idx + 1)]
    neg = [x for x in rets if x < 0]
    dvol = (sum(x * x for x in neg) / max(1, len(rets))) ** 0.5
    v_sc = _clamp100(100.0 - dvol * 42.0)
    # 3. RSI 14
    r_sub = calc_rsi(closes[: idx + 1], 14)
    r_sc = _clamp100(r_sub[-1] if r_sub and r_sub[-1] is not None else 50.0)
    # 4. Position vs period high
    w_hi = max(closes[max(0, idx - 251) : idx + 1])
    w_lo = min(closes[max(0, idx - 251) : idx + 1])
    h_sc = _clamp100((c - w_lo) / ((w_hi - w_lo) or 1.0) * 100.0)
    # 5. Short trend (vs MA20)
    ma20 = sum(closes[idx - 19 : idx + 1]) / 20.0
    st_sc = _clamp100(50.0 + (c / ma20 - 1.0) * 100.0 * 6.5)
    # 6. Long trend (vs MA120 or available)
    ln = min(120, idx + 1)
    ma_l = sum(closes[idx - ln + 1 : idx + 1]) / ln
    lt_sc = _clamp100(50.0 + (c / ma_l - 1.0) * 100.0 * 3.0)
    total = int(round((m_sc + v_sc + r_sc + h_sc + st_sc + lt_sc) / 6.0))
    return total, {
        "m": int(round(m_sc)),
        "v": int(round(v_sc)),
        "r": int(round(r_sc)),
        "h": int(round(h_sc)),
        "st": int(round(st_sc)),
        "lt": int(round(lt_sc)),
    }


FG_ASSET_META = {
    "KOSPI": {"label": "코스피", "kind": "kr_idx", "code": "KOSPI"},
    "KOSDAQ": {"label": "코스닥", "kind": "kr_idx", "code": "KOSDAQ"},
    "BTC": {"label": "암호화폐", "kind": "btc", "code": "KRW-BTC"},
    "NDX": {"label": "나스닥", "kind": "us_idx", "code": ".IXIC"},
    "DJI": {"label": "다우존스", "kind": "us_idx", "code": ".DJI"},
}


def compute_asset_fear_greed(asset="NDX", force=False):
    key = asset.upper() if asset.upper() in FG_ASSET_META else "NDX"
    meta = FG_ASSET_META[key]
    now = int(time.time())
    ck = f"__FG6:{key}"
    stale = None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ? AND range_key = ?",
                (ck, "fg6"),
            ).fetchone()
        if row:
            stale = json.loads(row[1])
            if not force and (now - row[0]) < SENT_TTL_SEC:
                return stale
    except Exception:
        pass

    closes = []
    as_of = ""
    try:
        if meta["kind"] == "btc":
            r = requests.get(f"https://api.upbit.com/v1/candles/days?market={meta['code']}&count=200", headers=HEADERS, timeout=6)
            if r.status_code == 200:
                rows = list(reversed(r.json()))
                closes = [float(x["trade_price"]) for x in rows if x.get("trade_price") is not None]
                if rows:
                    as_of = str(rows[-1].get("candle_date_time_kst") or "")[:10]
        else:
            end_dt = datetime.now(timezone.utc) + timedelta(days=1)
            start_dt = end_dt - timedelta(days=390)
            s_str = start_dt.strftime("%Y%m%d0000")
            e_str = end_dt.strftime("%Y%m%d0000")
            base = "domestic" if meta["kind"] == "kr_idx" else "foreign"
            r = requests.get(f"https://api.stock.naver.com/chart/{base}/index/{meta['code']}/day?startDateTime={s_str}&endDateTime={e_str}", headers=HEADERS, timeout=6)
            if r.status_code == 200 and isinstance(r.json(), list):
                rows = [x for x in r.json() if x.get("closePrice") is not None]
                closes = [float(x["closePrice"]) for x in rows]
                if rows:
                    d = str(rows[-1].get("localDate") or "")
                    as_of = f"{d[:4]}-{d[4:6]}-{d[6:8]}" if len(d) == 8 else d
    except Exception:
        return stale

    if len(closes) < 35:
        return stale

    last_i = len(closes) - 1
    score, axes = _score_6axis_at(closes, last_i)
    prev_d, _ = _score_6axis_at(closes, max(20, last_i - 1))
    prev_w, _ = _score_6axis_at(closes, max(20, last_i - 5))
    prev_m, _ = _score_6axis_at(closes, max(20, last_i - 21))
    prev_y, _ = _score_6axis_at(closes, max(20, last_i - min(250, last_i - 20)))

    hist30 = []
    for k in range(max(20, last_i - 29), last_i + 1):
        sc, _ = _score_6axis_at(closes, k)
        hist30.append(sc)

    out = {
        "asset": key,
        "label": meta["label"],
        "asOfDate": as_of,
        "score": score,
        "ratingKo": _fg_grade(score),
        "prevDay": prev_d,
        "prevWeek": prev_w,
        "prevMonth": prev_m,
        "prevYear": prev_y,
        "axes": [
            {"name": "지수 모멘텀", "score": axes["m"]},
            {"name": "하락 변동성", "score": axes["v"]},
            {"name": "RSI", "score": axes["r"]},
            {"name": "52주 고점", "score": axes["h"]},
            {"name": "단기 추세", "score": axes["st"]},
            {"name": "장기 추세", "score": axes["lt"]},
        ],
        "hist30": hist30,
        "min30": min(hist30) if hist30 else score,
        "avg30": round(sum(hist30) / len(hist30), 1) if hist30 else score,
        "max30": max(hist30) if hist30 else score,
    }
    try:
        with get_db() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                (ck, "fg6", now, json.dumps(out)),
            )
    except Exception:
        pass
    return out


def fetch_sentiment(force=False, indices=None, qqq_below_100=None):
    with ThreadPoolExecutor(max_workers=4) as ex:
        vf = ex.submit(fetch_vix_sentiment, force)
        ff = ex.submit(fetch_cnn_fear_greed, force)
        yf = ex.submit(fetch_us10y_sentiment, force)
        bf = ex.submit(fetch_btc_sentiment, force)
        vix = vf.result()
        fg = ff.result()
        us10y = yf.result()
        btc = bf.result()
    if indices is None:
        try:
            indices = fetch_indices(False)
        except Exception:
            indices = None
    macro = _build_macro_frame(vix, us10y, indices=indices, qqq_below_100=qqq_below_100)
    return {
        "vix": vix,
        "fearGreed": fg,
        "us10y": us10y,
        "btc": btc,
        "macro": macro,
        "updatedAt": datetime.now(timezone(timedelta(hours=9))).strftime("%m/%d %H:%M KST"),
    }


@app.get("/api/fear-greed")
def api_fear_greed():
    asset = (request.args.get("asset") or "NDX").strip().upper()
    force = request.args.get("force") == "1"
    res = compute_asset_fear_greed(asset, force=force)
    if not res:
        return jsonify(error="unavailable"), 502
    return jsonify(res)


def _format_earnings(date_str, is_est=True):
    try:
        dt = datetime.strptime(date_str, "%Y-%m-%d").date()
        today = datetime.now(timezone(timedelta(hours=9))).date()
        dday = (dt - today).days
        if dday < -1:
            return None
        lbl = f"{dt.month}/{dt.day} (D-Day)" if dday == 0 else (f"{dt.month}/{dt.day} (D-{dday})" if dday > 0 else f"{dt.month}/{dt.day} (D+{abs(dday)})")
        return {
            "date": date_str,
            "dday": dday,
            "label": lbl,
            "isEstimate": bool(is_est),
            "isSoon": 0 <= dday <= 7,
        }
    except Exception:
        return None


def fetch_earnings_date(symbol, force=False):
    sym = symbol.upper()
    if sym in KNOWN_ETFS:
        return None
    now = int(time.time())
    ck = f"__EARN:{sym}"
    stale = None
    try:
        with get_db() as conn:
            row = conn.execute(
                "SELECT fetched_at, payload FROM quote_cache WHERE symbol = ? AND range_key = ?",
                (ck, "earn"),
            ).fetchone()
        if row:
            cached = json.loads(row[1])
            ttl = EARN_TTL_SEC if cached.get("date") else 21600
            if not force and (now - row[0]) < ttl:
                return _format_earnings(cached["date"], cached.get("isEstimate", True)) if cached.get("date") else None
            if cached.get("date"):
                stale = _format_earnings(cached["date"], cached.get("isEstimate", True))
    except Exception:
        pass

    result_obj = {"date": None, "isEstimate": True}
    try:
        r = requests.get(
            f"https://finance.yahoo.com/quote/{sym}/",
            headers={
                "User-Agent": CNN_HEADERS["User-Agent"],
                "Accept-Language": "en-US,en;q=0.9",
            },
            timeout=5,
        )
        if r.status_code == 200:
            html = r.text
            m = re.search(r'"earningsDate":\[(\{"raw":\d+,"fmt":"(\d{4}-\d{2}-\d{2})"\})', html)
            if not m:
                m = re.search(r'\\"earningsDate\\":\[(\{\\"raw\\":\d+,\\"fmt\\":\\"(\d{4}-\d{2}-\d{2})\\"\})', html)
            if m:
                is_est = bool(re.search(r'isEarningsDateEstimate\\?":true', html))
                result_obj = {"date": m.group(2), "isEstimate": is_est}
    except Exception:
        return stale

    try:
        with get_db() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO quote_cache (symbol, range_key, fetched_at, payload) VALUES (?, ?, ?, ?)",
                (ck, "earn", now, json.dumps(result_obj)),
            )
    except Exception:
        pass
    return _format_earnings(result_obj["date"], result_obj["isEstimate"]) if result_obj["date"] else None


@app.get("/api/load")
def api_load():
    wl = load_watchlist_from_state()

    def _load_entry(entry):
        sym = entry["symbol"]
        try:
            data = overlay_realtime(fetch_chart(sym, force=False))
            item = summarize(data, entry.get("name"))
            item["isEtf"] = sym.upper() in KNOWN_ETFS
            item["earnings"] = fetch_earnings_date(sym, force=False)
            return item
        except Exception as e:
            return {
                "symbol": sym,
                "name": entry.get("name") or sym,
                "market": entry.get("market") or ("KR" if sym.endswith((".KS", ".KQ")) else "US"),
                "error": str(e),
            }

    with ThreadPoolExecutor(max_workers=4) as ex:
        idx_fut = ex.submit(fetch_indices, False)
        items = list(ex.map(_load_entry, wl))
        indices = idx_fut.result()
    qqq_below = None
    for it in items:
        if it.get("symbol") == "QQQ" and it.get("timing") and it["timing"].get("aboveMa100") is not None:
            qqq_below = not it["timing"]["aboveMa100"]
            break
    sentiment = fetch_sentiment(False, indices=indices, qqq_below_100=qqq_below)
    return jsonify(indices=indices, sentiment=sentiment, watchlist=items, defaults=DEFAULT_WATCHLIST)


@app.get("/api/sentiment")
def api_sentiment():
    force = request.args.get("force") == "1"
    return jsonify(fetch_sentiment(force=force))


@app.get("/api/indices")
def api_indices():
    force = request.args.get("force") == "1"
    return jsonify(indices=fetch_indices(force=force))


@app.get("/api/watchlist")
def api_watchlist():
    raw = (request.args.get("symbols") or "").strip()
    force = request.args.get("force") == "1"
    if raw:
        symbols = [s.strip().upper() for s in raw.split(",") if s.strip()][:30]
    else:
        symbols = [x["symbol"] for x in DEFAULT_WATCHLIST]

    name_map = {x["symbol"]: x["name"] for x in DEFAULT_WATCHLIST}

    def _load_one(sym):
        try:
            # Always keep 15m chart OHLCV cached; overlay_realtime fetches fresh live price (5s TTL)
            data = overlay_realtime(fetch_chart(sym, force=False))
            item = summarize(data, name_map.get(sym))
            item["isEtf"] = sym.upper() in KNOWN_ETFS
            item["earnings"] = fetch_earnings_date(sym, force=False)
            return item
        except Exception as e:
            return {
                "symbol": sym,
                "name": name_map.get(sym) or sym,
                "market": "KR" if sym.endswith((".KS", ".KQ")) else "US",
                "error": str(e),
            }

    with ThreadPoolExecutor(max_workers=4) as ex:
        items = list(ex.map(_load_one, symbols))
    return jsonify(items=items)


@app.get("/api/quote")
def api_quote():
    sym = (request.args.get("symbol") or "").strip().upper()
    if not sym:
        return jsonify(error="symbol required"), 400
    raw_iv = request.args.get("interval")
    interval = raw_iv if raw_iv in ("1d", "1wk", "1mo") else "1d"
    force = request.args.get("force") == "1"
    try:
        sent = fetch_sentiment(False)
        data = overlay_realtime(fetch_chart(sym, interval=interval, force=force), macro=sent.get("macro"))
        data["interval"] = interval
        return jsonify(data)
    except Exception as e:
        return jsonify(error=str(e)), 502


@app.get("/api/search")
def api_search():
    q = (request.args.get("q") or "").strip()
    if not q:
        return jsonify(results=[])
    results = []
    # 1. Primary: Naver stock autocomplete (supports Korean & English names + tickers)
    try:
        resp = requests.get(
            "https://ac.stock.naver.com/ac",
            params={"q": q, "target": "stock"},
            headers=HEADERS,
            timeout=6,
        )
        if resp.status_code == 200:
            for item in (resp.json().get("items") or []):
                nation = item.get("nationCode")
                if nation not in ("USA", "KOR"):
                    continue
                code = str(item.get("code") or "").strip().upper()
                if not code:
                    continue
                tcode = str(item.get("typeCode") or "").upper()
                if nation == "KOR":
                    sym = f"{code}.KQ" if "KOSDAQ" in tcode else f"{code}.KS"
                    market = "KR"
                else:
                    sym = code
                    market = "US"
                results.append(
                    {
                        "symbol": sym,
                        "name": item.get("name") or sym,
                        "exchange": item.get("typeName") or tcode or "",
                        "market": market,
                    }
                )
            if results:
                return jsonify(results=results[:10])
    except Exception:
        pass

    # 2. Fallback: Yahoo search
    try:
        resp = None
        for host in ("query2.finance.yahoo.com", "query1.finance.yahoo.com"):
            try:
                url = f"https://{host}/v1/finance/search"
                r = requests.get(
                    url,
                    params={"q": q, "quotesCount": 8, "newsCount": 0},
                    headers=HEADERS,
                    timeout=6,
                )
                if r.status_code == 200:
                    resp = r
                    break
            except Exception:
                continue
        if resp is None:
            return jsonify(results=[])
        quotes = resp.json().get("quotes") or []
        for item in quotes:
            sym = item.get("symbol")
            if not sym:
                continue
            qtype = item.get("quoteType", "")
            if qtype not in ("EQUITY", "ETF", "INDEX", ""):
                continue
            results.append(
                {
                    "symbol": sym,
                    "name": item.get("shortname") or item.get("longname") or sym,
                    "exchange": item.get("exchDisp") or item.get("exchange") or "",
                    "market": "KR" if sym.endswith((".KS", ".KQ")) else "US",
                }
            )
        return jsonify(results=results[:8])
    except Exception:
        return jsonify(results=[])


# ── Web Push (VAPID) Notifications ──
import base64 as _b64

try:
    from pywebpush import webpush, WebPushException
    from cryptography.hazmat.primitives.asymmetric import ec as _ec
    from cryptography.hazmat.primitives import serialization as _ser
    HAS_WEBPUSH = True
except Exception:
    HAS_WEBPUSH = False


def _ensure_push_tables():
    with get_db() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS push_meta (k TEXT PRIMARY KEY, v TEXT)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS push_subs (endpoint TEXT PRIMARY KEY, sub_json TEXT, cfg_json TEXT, updated_at INTEGER)"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS push_sent (dedup_key TEXT PRIMARY KEY, sent_at INTEGER)"
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS sync_state (k TEXT PRIMARY KEY, v TEXT, updated_at INTEGER)"
        )


@app.route("/api/ledger-sync", methods=["GET", "POST", "OPTIONS"])
def api_ledger_sync():
    _ensure_push_tables()
    cors_headers = {
        "Access-Control-Allow-Origin": "https://hermes512.github.io",
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type",
    }
    if request.method == "OPTIONS":
        return ("", 204, cors_headers)
    if request.method == "POST":
        body = request.get_json(silent=True) or {}
        vals = body.get("values")
        if not isinstance(vals, dict):
            return jsonify(ok=False, error="invalid values"), 400, cors_headers
        now = int(time.time())
        with get_db() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO sync_state (k, v, updated_at) VALUES ('ledger', ?, ?)",
                (json.dumps(vals, ensure_ascii=False), now),
            )
        return jsonify(ok=True, updatedAt=now, count=len(vals)), 200, cors_headers
    with get_db() as conn:
        row = conn.execute(
            "SELECT v, updated_at FROM sync_state WHERE k = 'ledger'"
        ).fetchone()
    if not row:
        return jsonify(ok=True, values={}, updatedAt=0), 200, cors_headers
    try:
        vals = json.loads(row[0] or "{}")
    except Exception:
        vals = {}
    return jsonify(ok=True, values=vals, updatedAt=row[1] or 0), 200, cors_headers


@app.route("/api/sync", methods=["GET", "POST"])
def api_sync():
    _ensure_push_tables()
    if request.method == "POST":
        body = request.get_json(silent=True) or {}
        vals = body.get("values")
        if not isinstance(vals, dict):
            return jsonify(ok=False, error="invalid values"), 400
        now = int(time.time())
        with get_db() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO sync_state (k, v, updated_at) VALUES ('main', ?, ?)",
                (json.dumps(vals, ensure_ascii=False), now),
            )
        return jsonify(ok=True, updatedAt=now, count=len(vals))
    with get_db() as conn:
        row = conn.execute("SELECT v, updated_at FROM sync_state WHERE k='main'").fetchone()
    if not row:
        return jsonify(ok=True, values={}, updatedAt=0)
    try:
        vals = json.loads(row[0] or "{}")
    except Exception:
        vals = {}
    return jsonify(ok=True, values=vals, updatedAt=row[1] or 0)


def _b64u(raw: bytes) -> str:
    return _b64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _get_vapid_keys():
    env_pub = os.environ.get("VAPID_PUBLIC_KEY", "").strip()
    env_priv = os.environ.get("VAPID_PRIVATE_KEY", "").strip()
    if env_pub and env_priv:
        return env_pub, env_priv
    _ensure_push_tables()
    with get_db() as conn:
        r_pub = conn.execute("SELECT v FROM push_meta WHERE k='vapid_pub'").fetchone()
        r_priv = conn.execute("SELECT v FROM push_meta WHERE k='vapid_priv'").fetchone()
        if r_pub and r_priv:
            return r_pub[0], r_priv[0]
        if not HAS_WEBPUSH:
            return "", ""
        priv_key = _ec.generate_private_key(_ec.SECP256R1())
        pub_bytes = priv_key.public_key().public_bytes(
            _ser.Encoding.X962, _ser.PublicFormat.UncompressedPoint
        )
        priv_num = priv_key.private_numbers().private_value.to_bytes(32, "big")
        pub_b64 = _b64u(pub_bytes)
        priv_b64 = _b64u(priv_num)
        conn.execute("INSERT OR REPLACE INTO push_meta (k, v) VALUES ('vapid_pub', ?)", (pub_b64,))
        conn.execute("INSERT OR REPLACE INTO push_meta (k, v) VALUES ('vapid_priv', ?)", (priv_b64,))
        return pub_b64, priv_b64


def _send_web_push(sub_dict, payload):
    if not HAS_WEBPUSH:
        return False, "pywebpush not installed"
    pub, priv = _get_vapid_keys()
    if not priv:
        return False, "vapid key missing"
    claims = {"sub": os.environ.get("VAPID_SUBJECT", "mailto:signal-desk@pickle.local")}
    try:
        webpush(
            subscription_info=sub_dict,
            data=json.dumps(payload, ensure_ascii=False),
            vapid_private_key=priv,
            vapid_claims=claims,
            timeout=10,
        )
        return True, "ok"
    except WebPushException as e:
        code = getattr(getattr(e, "response", None), "status_code", 0)
        if code in (404, 410):
            try:
                _ensure_push_tables()
                with get_db() as conn:
                    conn.execute("DELETE FROM push_subs WHERE endpoint=?", (sub_dict.get("endpoint", ""),))
            except Exception:
                pass
        return False, f"push_error_{code}"
    except Exception as e:
        return False, str(e)


@app.route("/api/push/public-key")
def api_push_public_key():
    if not HAS_WEBPUSH:
        return jsonify(enabled=False, error="pywebpush unavailable"), 503
    pub, _ = _get_vapid_keys()
    return jsonify(enabled=bool(pub), publicKey=pub)


@app.route("/api/push/subscribe", methods=["POST"])
def api_push_subscribe():
    _ensure_push_tables()
    body = request.get_json(silent=True) or {}
    sub = body.get("subscription") or {}
    ep = sub.get("endpoint")
    if not ep:
        return jsonify(ok=False, error="missing endpoint"), 400
    cfg = body.get("config") or {}
    with get_db() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO push_subs (endpoint, sub_json, cfg_json, updated_at) VALUES (?, ?, ?, ?)",
            (ep, json.dumps(sub), json.dumps(cfg, ensure_ascii=False), int(time.time())),
        )
    return jsonify(ok=True)


@app.route("/api/push/unsubscribe", methods=["POST"])
def api_push_unsubscribe():
    _ensure_push_tables()
    body = request.get_json(silent=True) or {}
    ep = body.get("endpoint") or ""
    if ep:
        with get_db() as conn:
            conn.execute("DELETE FROM push_subs WHERE endpoint=?", (ep,))
    return jsonify(ok=True)


@app.route("/api/push/test", methods=["POST"])
def api_push_test():
    _ensure_push_tables()
    body = request.get_json(silent=True) or {}
    sub = body.get("subscription")
    if sub and sub.get("endpoint"):
        ok, msg = _send_web_push(
            sub,
            {"title": "시그널 데스크 알림 연결 완료", "body": "이제 조건 도달 시 휴대폰 상단바로 바로 알려 드릴게요.", "tag": "sd-test", "url": "/"},
        )
        return jsonify(ok=ok, message=msg), (200 if ok else 500)
    with get_db() as conn:
        rows = conn.execute("SELECT sub_json FROM push_subs").fetchall()
    sent = 0
    for (sj,) in rows:
        ok, _ = _send_web_push(
            json.loads(sj),
            {"title": "시그널 데스크 알림 테스트", "body": "휴대폰 웹 푸시가 정상 작동 중이에요.", "tag": "sd-test", "url": "/"},
        )
        if ok:
            sent += 1
    return jsonify(ok=sent > 0, sent=sent)


@app.route("/api/push/check", methods=["GET", "POST"])
def api_push_check():
    _ensure_push_tables()
    now = int(time.time())
    with get_db() as conn:
        rows = conn.execute("SELECT endpoint, sub_json, cfg_json FROM push_subs").fetchall()
    if not rows:
        return jsonify(ok=True, subscribers=0, sent=0, alerts=[])

    # Collect unique symbols across subscribers
    all_syms = set()
    parsed = []
    for ep, sj, cj in rows:
        sub = json.loads(sj)
        cfg = json.loads(cj or "{}")
        syms = cfg.get("symbols") or [d["symbol"] for d in DEFAULT_WATCHLIST]
        all_syms.update(syms)
        parsed.append((ep, sub, cfg, syms))

    # Fetch live signals in parallel
    quotes = {}
    def _q(sym):
        try:
            d = build_quote(sym, interval="1d", force=True)
            if d and not d.get("error"):
                return sym, d
        except Exception:
            pass
        return sym, None

    with ThreadPoolExecutor(max_workers=6) as ex:
        for sym, d in ex.map(_q, list(all_syms)):
            if d:
                quotes[sym] = d

    day_key = time.strftime("%Y-%m-%d", time.gmtime(now + 9 * 3600))
    total_sent = 0
    all_alerts = []
    with get_db() as conn:
        for ep, sub, cfg, syms in parsed:
            if cfg.get("enabled") is False:
                continue
            rsi_low = float(cfg.get("rsiLow", 30))
            rsi_high = float(cfg.get("rsiHigh", 70))
            cci_low = float(cfg.get("cciLow", -100))
            cci_high = float(cfg.get("cciHigh", 100))
            use_ma = cfg.get("ma", True)
            use_rsi = cfg.get("rsi", True)
            use_cci = cfg.get("cci", True)
            targets = cfg.get("targets") or {}
            hits = []
            for sym in syms:
                d = quotes.get(sym)
                if not d:
                    continue
                lt = d.get("latest") or {}
                ev = d.get("eval") or {}
                p = d.get("price")
                name = d.get("name") or sym
                cur = "₩" if d.get("currency") == "KRW" else "$"
                p_str = f"{cur}{p:,.0f}" if d.get("currency") == "KRW" else f"{cur}{p:,.2f}"
                if use_ma and ev.get("ma_cross") in ("golden_5_20", "dead_5_20"):
                    lbl = "골든크로스" if ev["ma_cross"] == "golden_5_20" else "데드크로스"
                    hits.append((f"{sym}:ma:{ev['ma_cross']}:{day_key}", f"{name} {lbl} ({p_str})"))
                if use_rsi and lt.get("rsi") is not None:
                    if lt["rsi"] <= rsi_low:
                        hits.append((f"{sym}:rsi_low:{day_key}", f"{name} RSI 과매도 {lt['rsi']:.1f} ({p_str})"))
                    elif lt["rsi"] >= rsi_high:
                        hits.append((f"{sym}:rsi_high:{day_key}", f"{name} RSI 과매수 {lt['rsi']:.1f} ({p_str})"))
                if use_cci and lt.get("cci") is not None:
                    if lt["cci"] <= cci_low:
                        hits.append((f"{sym}:cci_low:{day_key}", f"{name} CCI 과매도 {lt['cci']:.0f} ({p_str})"))
                    elif lt["cci"] >= cci_high:
                        hits.append((f"{sym}:cci_high:{day_key}", f"{name} CCI 과매수 {lt['cci']:.0f} ({p_str})"))
                tg = targets.get(sym) or {}
                if tg.get("buy") and p is not None and float(p) <= float(tg["buy"]):
                    hits.append((f"{sym}:tbuy:{tg['buy']}:{day_key}", f"{name} 매수 목표가 도달 ({p_str})"))
                if tg.get("sell") and p is not None and float(p) >= float(tg["sell"]):
                    hits.append((f"{sym}:tsell:{tg['sell']}:{day_key}", f"{name} 매도 목표가 도달 ({p_str})"))

            new_msgs = []
            for dk, msg in hits:
                full_dk = f"{ep[-20:]}|{dk}"
                seen = conn.execute("SELECT 1 FROM push_sent WHERE dedup_key=?", (full_dk,)).fetchone()
                if not seen:
                    conn.execute("INSERT OR REPLACE INTO push_sent (dedup_key, sent_at) VALUES (?, ?)", (full_dk, now))
                    new_msgs.append(msg)
            if new_msgs:
                all_alerts.extend(new_msgs)
                ok, _ = _send_web_push(
                    sub,
                    {
                        "title": f"시그널 데스크 알림 ({len(new_msgs)}건)",
                        "body": " · ".join(new_msgs[:3]) + (f" 외 {len(new_msgs)-3}건" if len(new_msgs) > 3 else ""),
                        "tag": f"sd-{day_key}",
                        "url": "/",
                    },
                )
                if ok:
                    total_sent += 1
    return jsonify(ok=True, subscribers=len(parsed), sent=total_sent, alerts=all_alerts)


@app.route("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.route("/manifest.json")
def manifest():
    return send_from_directory(app.static_folder, "manifest.json")


@app.route("/sw.js")
def sw():
    return send_from_directory(app.static_folder, "sw.js", mimetype="application/javascript")


@app.route("/<path:filename>")
def static_files(filename):
    if filename.startswith("api/"):
        return jsonify(error="not found"), 404
    return send_from_directory(app.static_folder, filename)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
