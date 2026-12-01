import os
import time
import threading
import json
from concurrent.futures import ThreadPoolExecutor
import requests
from datetime import datetime, timedelta
from flask import Flask, jsonify, render_template, request
import pandas as pd
import numpy as np
import akshare as ak
from zoneinfo import ZoneInfo

app = Flask(__name__)
CACHE, CACHE_LOCK, CACHE_SECONDS = {}, threading.Lock(), 300
CONTEXT_CACHE, CONTEXT_LOCK = {}, threading.Lock()
CONTEXT_SECONDS = 6 * 60 * 60

DEFAULT_CODES = ["600519", "000858", "300750", "002594", "601318", "600036", "000333", "002415"]
STOCK_NAMES = {
    "600519": "贵州茅台", "000858": "五粮液", "300750": "宁德时代",
    "002594": "比亚迪", "601318": "中国平安", "600036": "招商银行",
    "000333": "美的集团", "002415": "海康威视"
}
STOCK_NAME_CACHE, STOCK_NAME_LOCK = {}, threading.Lock()
MARKET_INDEXES = {"sh000001": "上证指数", "sz399001": "深证成指", "sz399006": "创业板指"}

def normalize_code(code):
    code = str(code).strip().replace(".", "")
    if len(code) != 6 or not code.isdigit():
        raise ValueError("股票代码应为6位数字")
    return code

def market_symbol(code):
    return ("sh" if code.startswith(("6", "9")) else "sz") + code

def get_stock_name(code):
    if code in STOCK_NAMES:
        return STOCK_NAMES[code]
    with STOCK_NAME_LOCK:
        if code in STOCK_NAME_CACHE:
            return STOCK_NAME_CACHE[code]
    try:
        r = requests.get("https://qt.gtimg.cn/q=" + market_symbol(code),
                         headers={"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"},
                         timeout=(3, 6))
        r.raise_for_status()
        raw = r.content.decode("gbk", errors="replace").strip()
        fields = raw.split("=", 1)[1].strip().strip('";').split("~")
        if len(fields) > 2 and fields[1].strip() and fields[1].strip() != code:
            name = fields[1].strip()
            with STOCK_NAME_LOCK:
                STOCK_NAME_CACHE[code] = name
            return name
    except Exception:
        pass
    return "名称获取失败"

def get_tencent_history(code, days=260):
    symbol = market_symbol(code)
    url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
    params = {"_var": "kline_dayqfq", "param": f"{symbol},day,,,{max(days, 120)},qfq"}
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
               "Referer": "https://finance.qq.com/", "Accept": "application/json, text/javascript, */*; q=0.01",
               "Connection": "close"}
    response = requests.get(url, params=params, headers=headers, timeout=(3, 6))
    response.raise_for_status()
    raw = response.text.strip()
    if "=" in raw and not raw.lstrip().startswith("{"):
        raw = raw.split("=", 1)[1].strip().rstrip(";")
    payload = json.loads(raw)
    node = (payload.get("data") or {}).get(symbol)
    if not node:
        raise RuntimeError("腾讯行情响应中没有该股票")
    rows = node.get("qfqday") or node.get("day") or node.get("qfq_day")
    if not rows:
        raise RuntimeError("腾讯行情未返回日K线")
    return parse_rows(rows, days, "腾讯历史K线")

def parse_rows(rows, days, source):
    parsed = []
    for row in rows or []:
        if isinstance(row, str):
            row = row.split(",")
        if isinstance(row, dict):
            row = [row.get("day") or row.get("date"), row.get("open"), row.get("close"),
                   row.get("high"), row.get("low"), row.get("volume", 0)]
        if not isinstance(row, (list, tuple)) or len(row) < 5:
            continue
        try:
            date = pd.to_datetime(row[0], errors="coerce")
            op, close, high, low = [float(str(v).replace(",", "")) for v in row[1:5]]
            try:
                volume = float(str(row[5]).replace(",", "")) if len(row) > 5 else 0.0
            except (TypeError, ValueError):
                volume = 0.0
            if (pd.isna(date) or not all(np.isfinite(v) for v in (op, close, high, low, volume))
                    or min(op, close, high, low) <= 0 or volume < 0):
                continue
            # Reject malformed bars rather than letting bad OHLC data distort ATR,
            # breakout levels and the simulated stop/entry prices.
            if high < max(op, close, low) or low > min(op, close, high):
                continue
            parsed.append({"date": date, "open": op, "close": close, "high": high,
                           "low": low, "volume": volume})
        except (TypeError, ValueError, IndexError):
            continue
    df = pd.DataFrame(parsed)
    if df.empty:
        raise RuntimeError(f"{source}行情数据解析后为空（原始记录数：{len(rows or [])}）")
    df = (df.dropna(subset=["date", "open", "close", "high", "low"])
            .sort_values("date").drop_duplicates(subset=["date"], keep="last")
            .tail(days).reset_index(drop=True))
    if len(df) < 70:
        raise RuntimeError(f"{source}有效历史K线不足70根（仅{len(df)}根）")
    df["source"] = source
    return df

def get_eastmoney_history(code, days=260, adjust="qfq"):
    """Fetch adjusted daily stock bars directly from Eastmoney as an independent fallback."""
    secid = ("1." if code.startswith(("6", "9")) else "0.") + code
    url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    params = {
        "secid": secid, "klt": "101", "fqt": "1" if adjust == "qfq" else "0",
        "lmt": str(max(days, 120)), "end": "20500101",
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61"
    }
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
        "Referer": "https://quote.eastmoney.com/",
        "Accept": "application/json,text/plain,*/*",
        "Connection": "close"
    }
    response = requests.get(url, params=params, headers=headers, timeout=(4, 12))
    response.raise_for_status()
    payload = response.json()
    data = payload.get("data") or {}
    rows = [line.split(",") for line in (data.get("klines") or [])]
    if not rows:
        raise RuntimeError("东方财富未返回日K线")
    return parse_rows(rows, days, "东方财富历史K线")


def get_history(code, days=260, allow_fallback=True):
    key, now = ("stock", code, days), time.time()
    with CACHE_LOCK:
        item = CACHE.get(key)
        if item and now - item["time"] < CACHE_SECONDS:
            return item["data"].copy()
    errors = []
    try:
        df = get_tencent_history(code, days)
        with CACHE_LOCK:
            CACHE[key] = {"time": now, "data": df.copy()}
        return df
    except Exception as exc:
        errors.append(f"腾讯：{exc}")
    if not allow_fallback:
        raise RuntimeError(f"腾讯行情暂不可用：{errors[-1] if errors else '未知错误'}")

    # Try Eastmoney's direct historical-K-line API before AkShare, whose
    # upstream providers may be unreachable from the hosting environment.
    for adjust in ("qfq", ""):
        try:
            df = get_eastmoney_history(code, days, adjust=adjust)
            with CACHE_LOCK:
                CACHE[key] = {"time": now, "data": df.copy()}
            return df
        except Exception as exc:
            errors.append(f"东方财富({adjust or '不复权'})：{exc}")

    end = datetime.now().strftime("%Y%m%d")
    start = (datetime.now() - timedelta(days=max(days * 2, 400))).strftime("%Y%m%d")
    for adjust in ("qfq", ""):
        try:
            df = ak.stock_zh_a_hist(symbol=code, period="daily", start_date=start, end_date=end, adjust=adjust)
            if df is None or df.empty:
                raise RuntimeError("返回空数据")
            df = df.rename(columns={"日期":"date", "开盘":"open", "收盘":"close", "最高":"high",
                                    "最低":"low", "成交量":"volume"})
            for col in ["open", "close", "high", "low", "volume"]:
                df[col] = pd.to_numeric(df[col], errors="coerce")
            df["date"] = pd.to_datetime(df["date"])
            df = df.dropna(subset=["date", "open", "close", "high", "low"]).sort_values("date").tail(days).reset_index(drop=True)
            if len(df) < 70:
                raise RuntimeError(f"有效历史K线不足70根（仅{len(df)}根）")
            df["source"] = "AkShare备用源"
            with CACHE_LOCK:
                CACHE[key] = {"time": now, "data": df.copy()}
            return df
        except Exception as exc:
            errors.append(f"AkShare({adjust or '不复权'})：{exc}")
    raise RuntimeError(f"获取 {code} 行情失败；" + "；".join(errors))

def get_index_history(symbol, days=100):
    key, now = ("index", symbol, days), time.time()
    with CONTEXT_LOCK:
        item = CONTEXT_CACHE.get(key)
        if item and now - item["time"] < CONTEXT_SECONDS:
            return item["data"].copy()
    errors = []
    df = None

    # Tencent may return index K-lines as CSV strings rather than arrays.
    try:
        url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
        r = requests.get(url, params={"param": f"{symbol},day,,,{days}"},
                         headers={"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                                  "Referer":"https://gu.qq.com/", "Accept":"application/json,text/plain,*/*"},
                         timeout=(4, 10))
        r.raise_for_status()
        raw = r.text.strip()
        if "=" in raw and not raw.lstrip().startswith("{"):
            raw = raw.split("=", 1)[1].strip().rstrip(";")
        payload = json.loads(raw)
        node = (payload.get("data") or {}).get(symbol) or {}
        rows = node.get("day") or node.get("qfqday") or node.get("qfq_day") or []
        df = parse_rows(rows, days, "腾讯指数")
    except Exception as exc:
        errors.append(f"腾讯：{type(exc).__name__}: {exc}")

    # Sina daily K-line endpoint; scale=240 represents daily bars.
    if df is None:
        try:
            url = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
            params = {"symbol": symbol, "scale": "240", "ma": "no", "datalen": str(max(days, 100))}
            r = requests.get(url, params=params,
                             headers={"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                                      "Referer":"https://finance.sina.com.cn/", "Accept":"application/json,text/plain,*/*"},
                             timeout=(4, 12))
            r.raise_for_status()
            rows = r.json()
            if not isinstance(rows, list) or not rows:
                raise RuntimeError(f"新浪返回空数据：{str(r.text)[:160]}")
            df = parse_rows(rows, days, "新浪指数")
        except Exception as exc:
            errors.append(f"新浪：{type(exc).__name__}: {exc}")

    # Eastmoney is retained as a third independent fallback.
    if df is None:
        try:
            secid = ("1." if symbol.startswith("sh") else "0.") + symbol[2:]
            url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
            params = {"secid":secid, "klt":"101", "fqt":"0", "lmt":str(days),
                      "end":"20500101", "fields1":"f1,f2,f3,f4,f5,f6",
                      "fields2":"f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61"}
            r = requests.get(url, params=params,
                             headers={"User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
                                      "Referer":"https://quote.eastmoney.com/", "Accept":"application/json,text/plain,*/*"},
                             timeout=(4, 12))
            r.raise_for_status()
            data = r.json().get("data") or {}
            rows = [line.split(",") for line in (data.get("klines") or [])]
            df = parse_rows(rows, days, "东方财富指数")
        except Exception as exc:
            errors.append(f"东方财富：{type(exc).__name__}: {exc}")

    if df is None:
        raise RuntimeError("指数行情源均不可用；" + "；".join(errors))
    with CONTEXT_LOCK:
        CONTEXT_CACHE[key] = {"time": now, "data": df.copy()}
    return df

def get_cached_context(key, loader):
    now = time.time()
    with CONTEXT_LOCK:
        item = CONTEXT_CACHE.get(key)
        if item and now - item["time"] < CONTEXT_SECONDS:
            return item["data"]
    value = loader()
    with CONTEXT_LOCK:
        CONTEXT_CACHE[key] = {"time": now, "data": value}
    return value

def market_context(force=False):
    cache_key = ("market-context",)
    now = time.time()
    if not force:
        with CONTEXT_LOCK:
            cached = CONTEXT_CACHE.get(cache_key)
            if cached and now - cached["time"] < 300:
                return dict(cached["data"])

    def load_one(item):
        symbol, name = item
        d = calc_indicators(confirmed_daily_bars(get_index_history(symbol, 100)))
        x = d.iloc[-1]
        score = (4 if x.close > x.ema20 else 0) + (3 if x.ema5 > x.ema20 else 0) + (3 if x.close > d.iloc[-6].close else 0)
        ret = float(x.close / d.iloc[-6].close - 1) * 100
        return name, score, ret

    scores, returns, names, diagnostics = [], [], [], []
    with ThreadPoolExecutor(max_workers=3) as pool:
        future_map = {pool.submit(load_one, item): item for item in MARKET_INDEXES.items()}
        for future, (symbol, index_name) in future_map.items():
            try:
                name, score, ret = future.result(timeout=15)
                names.append(name); scores.append(score); returns.append(ret)
                diagnostics.append({"name": name, "symbol": symbol, "ok": True, "score": score,
                                    "return_5d": round(ret, 2)})
            except Exception as exc:
                message = f"{type(exc).__name__}: {exc}"
                diagnostics.append({"name": index_name, "symbol": symbol, "ok": False, "error": message})
                app.logger.warning("市场指数获取失败 %s(%s): %s", index_name, symbol, message)
    if not scores:
        result = {"score": None, "state": "数据暂缺", "detail": "三个指数均未取得有效数据（不影响个股扫描）",
                  "errors": diagnostics}
    else:
        score = round(float(np.mean(scores)))
        state = "偏强" if score >= 7 else ("震荡" if score >= 4 else "偏弱")
        if len(scores) < len(MARKET_INDEXES):
            state = "部分可用·" + state
        result = {"score": score, "state": state, "detail": "、".join(names),
                  "return_5d": round(float(np.mean(returns)), 2), "errors": diagnostics}
    with CONTEXT_LOCK:
        CONTEXT_CACHE[cache_key] = {"time": now, "data": dict(result)}
    return result

def get_stock_sector(code):
    def load():
        info = ak.stock_individual_info_em(symbol=code)
        if info is None or info.empty:
            return ""
        row = info[info["item"].astype(str).str.contains("行业", na=False)]
        return str(row.iloc[0]["value"]).strip() if not row.empty else ""
    try:
        return get_cached_context(("sector-name", code), load)
    except Exception:
        return ""

def get_sector_history(sector):
    def load():
        end = datetime.now().strftime("%Y%m%d")
        start = (datetime.now() - timedelta(days=520)).strftime("%Y%m%d")
        d = ak.stock_board_industry_hist_em(symbol=sector, period="日k", start_date=start, end_date=end, adjust="")
        if d is None or d.empty:
            raise RuntimeError("板块历史数据为空")
        d = d.rename(columns={"日期":"date", "开盘":"open", "收盘":"close", "最高":"high", "最低":"low", "成交量":"volume"})
        d["date"] = pd.to_datetime(d["date"])
        for c in ["open", "close", "high", "low", "volume"]:
            d[c] = pd.to_numeric(d[c], errors="coerce")
        d = d.dropna(subset=["date", "open", "close", "high", "low"]).sort_values("date").tail(260).reset_index(drop=True)
        if len(d) < 30:
            raise RuntimeError("板块历史数据不足")
        return d
    return get_cached_context(("sector-history-v2", sector), load)

def confirmed_daily_bars(df):
    """Ignore today's unfinished daily candle during China A-share trading hours."""
    if df is None or df.empty or "date" not in df.columns:
        return df
    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    minute_of_day = now.hour * 60 + now.minute
    if now.weekday() < 5 and 9 * 60 + 30 <= minute_of_day < 15 * 60 + 10:
        dates = pd.to_datetime(df["date"], errors="coerce").dt.date
        completed = df.loc[dates < now.date()].copy()
        if len(completed) >= 70:
            return completed.reset_index(drop=True)
    return df.copy()


def calc_indicators(df):
    """Calculate stable daily indicators used by both live scans and historical signals."""
    d = df.copy()
    for n in [5, 10, 20, 60]:
        d[f"ema{n}"] = d["close"].ewm(span=n, adjust=False).mean()
    d["ema20_slope"] = (d["ema20"] / d["ema20"].shift(5) - 1) * 100
    d["ema60_slope"] = (d["ema60"] / d["ema60"].shift(10) - 1) * 100

    d["dif"] = d["close"].ewm(span=12, adjust=False).mean() - d["close"].ewm(span=26, adjust=False).mean()
    d["dea"] = d["dif"].ewm(span=9, adjust=False).mean()
    d["macd"] = (d["dif"] - d["dea"]) * 2

    delta = d["close"].diff()
    avg_gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    avg_loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = 100 - 100 / (1 + rs)
    rsi = rsi.mask((avg_loss == 0) & (avg_gain > 0), 100)
    rsi = rsi.mask((avg_gain == 0) & (avg_loss > 0), 0)
    d["rsi"] = rsi.fillna(50)

    prev = d["close"].shift(1)
    tr = pd.concat([(d["high"] - d["low"]), (d["high"] - prev).abs(),
                    (d["low"] - prev).abs()], axis=1).max(axis=1)
    d["atr"] = tr.ewm(alpha=1/14, adjust=False, min_periods=14).mean()

    up_move = d["high"].diff()
    down_move = -d["low"].diff()
    plus_dm = pd.Series(np.where((up_move > down_move) & (up_move > 0), up_move, 0.0), index=d.index)
    minus_dm = pd.Series(np.where((down_move > up_move) & (down_move > 0), down_move, 0.0), index=d.index)
    plus_di = 100 * plus_dm.ewm(alpha=1/14, adjust=False, min_periods=14).mean() / d["atr"].replace(0, np.nan)
    minus_di = 100 * minus_dm.ewm(alpha=1/14, adjust=False, min_periods=14).mean() / d["atr"].replace(0, np.nan)
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
    d["adx"] = dx.ewm(alpha=1/14, adjust=False, min_periods=14).mean().fillna(0)
    d["plus_di"] = plus_di.fillna(0)
    d["minus_di"] = minus_di.fillna(0)

    d["vol_ma20"] = d["volume"].rolling(20).mean()
    d["vol_ratio"] = d["volume"] / d["vol_ma20"].replace(0, np.nan)
    d["high20"] = d["high"].shift(1).rolling(20).max()
    bar_range = (d["high"] - d["low"]).replace(0, np.nan)
    d["close_position"] = ((d["close"] - d["low"]) / bar_range).clip(0, 1).fillna(0.5)
    d["change_pct"] = (d["close"] / prev - 1) * 100
    d["gap_pct"] = (d["open"] / prev - 1) * 100
    return d


def calculate_signal_snapshot(x, p, market, sector_score):
    """One scoring/entry decision shared by live scans and historical K-line markers."""
    reasons = []
    vr = float(x.vol_ratio) if pd.notna(x.vol_ratio) else 0.0
    adx = float(x.adx) if pd.notna(x.adx) else 0.0
    slope20 = float(x.ema20_slope) if pd.notna(x.ema20_slope) else 0.0
    close_pos = float(x.close_position) if pd.notna(x.close_position) else 0.5
    distance = (float(x.close) / float(x.ema20) - 1) * 100 if x.ema20 else 0.0
    atr_pct = float(x.atr / x.close * 100) if x.close else 99.0
    daily_change = float(x.change_pct) if pd.notna(x.change_pct) else 0.0
    gap_pct = float(x.gap_pct) if pd.notna(x.gap_pct) else 0.0
    rsi = float(x.rsi)
    directional_strength = float(x.plus_di) > float(x.minus_di)

    uptrend = bool(x.ema5 > x.ema10 > x.ema20 and x.close > x.ema20
                   and slope20 > 0 and directional_strength)
    breakout = (pd.notna(x.high20) and x.close > x.high20 and vr >= 1.2
                and close_pos >= 0.65 and distance <= 6 and rsi <= 72
                and daily_change <= 7 and directional_strength)
    pullback = (uptrend and x.low <= x.ema10 * 1.015 and x.close >= x.ema10
                and x.close > p.close and 0.45 <= rsi <= 68
                and 0.65 <= vr <= 1.4 and distance <= 4)
    if breakout:
        setup = "放量突破"
    elif pullback:
        setup = "缩量回踩企稳"
    else:
        setup = "暂无有效买点"

    # Trend quality: alignment, price position, EMA20 slope, ADX and MACD.
    trend = 8 if x.ema5 > x.ema10 > x.ema20 else (4 if x.ema5 > x.ema10 else 0)
    trend += 5 if x.close > x.ema20 else 0
    trend += 3 if x.close > x.ema60 else 0
    trend += 4 if slope20 > 0.3 else (2 if slope20 > 0 else 0)
    trend += 3 if adx >= 25 and directional_strength else (2 if adx >= 18 and directional_strength else 0)
    trend += 2 if x.macd > 0 and x.dif > x.dea else 0
    trend = min(25, trend)
    if trend >= 18:
        reasons.append("中短期均线与趋势强度较好")
    elif trend < 10:
        reasons.append("趋势结构偏弱，避免逆势抄底")

    # Volume/price quality rewards constructive participation, not volume alone.
    volume = 6 if 1.2 <= vr <= 2.5 else (4 if vr > 2.5 else (3 if 0.9 <= vr < 1.2 else 0))
    volume += 5 if close_pos >= 0.70 else (3 if close_pos >= 0.55 else 0)
    volume += 3 if x.close > p.close else 0
    volume += 4 if x.close > p.close and vr >= 1.2 else 0
    volume = min(20, volume)
    if vr >= 1.2 and x.close > p.close and close_pos >= 0.6:
        reasons.append("放量收强，买盘承接较好")
    elif x.close < p.close and vr < 1:
        reasons.append("回调缩量，观察支撑是否有效")

    # Entry location is deliberately separated from the overall trend score.
    if setup == "放量突破":
        entry = 15
        reasons.append("放量突破近20日高点，收盘位置较强")
    elif setup == "缩量回踩企稳":
        entry = 14
        reasons.append("上升趋势中回踩EMA10后收复，量能收敛")
    elif uptrend and -1.5 <= distance <= 2.5 and 42 <= rsi <= 68:
        entry = 8
        reasons.append("处于上升趋势均线附近，等待明确转强K线")
    elif uptrend and 2.5 < distance <= 5:
        entry = 5
        reasons.append("趋势仍偏强，但入场位置略高")
    else:
        entry = 0
    if distance > 6:
        reasons.append("偏离EMA20超过6%，不追高")
    if rsi > 72:
        reasons.append("RSI偏热，等待回落或横盘消化")

    # Risk score rewards manageable volatility and avoids abnormal gap/extension.
    risk = 3 if 45 <= rsi <= 68 else (1 if 38 <= rsi < 45 or 68 < rsi <= 72 else 0)
    risk += 2 if atr_pct <= 3.5 else (1 if atr_pct <= 5 else 0)
    risk += 2 if x.close > x.ema60 else 0
    risk += 2 if abs(distance) <= 5 else (1 if abs(distance) <= 7 else 0)
    risk += 1 if abs(gap_pct) <= 3 and abs(daily_change) <= 6 else 0
    risk = min(10, risk)
    if atr_pct >= 5:
        reasons.append("ATR波动率偏高，需降低仓位并放宽噪声容忍度")
    if abs(gap_pct) >= 4:
        reasons.append("当日跳空幅度较大，谨慎按收盘信号追入")

    parts = {"大盘": market.get("score"), "板块": sector_score,
             "趋势": trend, "量价": volume, "买点": entry, "风控": risk}
    weights = {"大盘": 10, "板块": 20, "趋势": 25, "量价": 20, "买点": 15, "风控": 10}
    earned = sum(parts[k] for k in parts if parts[k] is not None)
    available = sum(weights[k] for k in parts if parts[k] is not None)
    score = int(round(earned / available * 100)) if available else 0

    missing = []
    if market.get("score") is None:
        missing.append("大盘")
    if sector_score is None:
        missing.append("板块")
    if missing:
        reasons.append("未取得" + "、".join(missing) + "数据，综合分按可用维度折算")

    # A high composite score is not itself a buy trigger: require a concrete setup.
    if score >= 85 and setup != "暂无有效买点":
        signal = "强势关注"
    elif score >= 70 and setup != "暂无有效买点":
        signal = "关注买入"
    elif score >= 55:
        signal = "等待回踩"
    elif score >= 40:
        signal = "观望"
    else:
        signal = "暂不介入"

    if distance > 6 or rsi > 72 or atr_pct >= 7 or abs(gap_pct) >= 6:
        if signal in ("强势关注", "关注买入"):
            signal = "等待回踩"
    if market.get("score") is not None and market["score"] <= 2 and signal in ("强势关注", "关注买入"):
        signal = "等待回踩"
        reasons.append("大盘环境偏弱，暂缓新开仓")

    return {"score": score, "signal": signal, "scores": parts, "missing": missing,
            "reasons": reasons, "trend": trend, "volume": volume, "entry": entry,
            "risk": risk, "atr_pct": atr_pct, "distance": distance, "vol_ratio": vr,
            "adx": round(adx, 1), "ema20_slope": round(slope20, 2),
            "entry_setup": setup, "breakout": bool(breakout), "pullback": bool(pullback)}


def historical_context_by_date(sector_name=""):
    market_parts = {}
    for symbol in MARKET_INDEXES:
        try:
            idx = calc_indicators(confirmed_daily_bars(get_index_history(symbol, 260)))
            for i in range(5, len(idx)):
                row, prev5 = idx.iloc[i], idx.iloc[i-5]
                date = pd.to_datetime(row.date).strftime("%Y-%m-%d")
                score = (4 if row.close > row.ema20 else 0) + (3 if row.ema5 > row.ema20 else 0) + (3 if row.close > prev5.close else 0)
                ret = float(row.close / prev5.close - 1) * 100 if prev5.close else 0
                market_parts.setdefault(date, []).append((score, ret))
        except Exception as exc:
            app.logger.warning("历史大盘背景获取失败 %s: %s", symbol, exc)

    market_by_date = {}
    for date, values in market_parts.items():
        market_by_date[date] = {"score": round(float(np.mean([v[0] for v in values]))),
                                "return_5d": float(np.mean([v[1] for v in values]))}

    sector_by_date = {}
    if sector_name and "（板块行情暂缺）" not in sector_name:
        try:
            sd = calc_indicators(confirmed_daily_bars(get_sector_history(sector_name)))
            for i in range(5, len(sd)):
                row, prev5 = sd.iloc[i], sd.iloc[i-5]
                date = pd.to_datetime(row.date).strftime("%Y-%m-%d")
                value = (8 if row.close > row.ema20 else 0) + (5 if row.ema5 > row.ema20 else 0)
                value += 4 if row.close > prev5.close else 0
                market_ret = market_by_date.get(date, {}).get("return_5d")
                sector_ret = float(row.close / prev5.close - 1) * 100 if prev5.close else 0
                if market_ret is not None and sector_ret > market_ret:
                    value += 3
                sector_by_date[date] = value
        except Exception as exc:
            app.logger.warning("历史板块背景获取失败 %s: %s", sector_name, exc)
    return market_by_date, sector_by_date


def detect_swing_markers(df, code, sector_name="", current_market=None, current_sector_score=None):
    """Generate non-lookahead swing markers with ATR protection and trend exits."""
    market_by_date, sector_by_date = historical_context_by_date(sector_name)
    marks = []
    in_swing = False
    entry_close = entry_atr = peak_close = protective_stop = None
    bars_held = 0
    weak_close_days = 0

    for i in range(1, len(df)):
        row, prev = df.iloc[i], df.iloc[i-1]
        date = pd.to_datetime(row.date).strftime("%Y-%m-%d")
        market = market_by_date.get(date, {"score": None, "return_5d": None})
        sector_score = sector_by_date.get(date)
        if i == len(df) - 1:
            if current_market is not None:
                market = current_market
            if current_sector_score is not None:
                sector_score = current_sector_score

        snapshot = calculate_signal_snapshot(row, prev, market, sector_score)
        atr = float(row.atr) if pd.notna(row.atr) and row.atr > 0 else max(float(row.close) * 0.02, 0.01)
        next_open = round(float(df.iloc[i + 1].open), 3) if i + 1 < len(df) else None
        buy_condition = snapshot["signal"] in ("强势关注", "关注买入")

        if not in_swing and buy_condition:
            marks.append({"date": date, "type": "buy", "label": "买",
                          "price": round(float(row.low) - atr * 0.25, 3),
                          "close": round(float(row.close), 3),
                          "execution_price": next_open, "execution_date": (
                              pd.to_datetime(df.iloc[i + 1].date).strftime("%Y-%m-%d") if i + 1 < len(df) else None),
                          "score": snapshot["score"], "signal": snapshot["signal"],
                          "setup": snapshot["entry_setup"],
                          "reason": snapshot["signal"] + "：" + snapshot["entry_setup"] + "；综合评分" +
                                    str(snapshot["score"]) + "分；" + "、".join(snapshot["reasons"])})
            in_swing = True
            entry_close, entry_atr, peak_close = float(row.close), atr, float(row.close)
            protective_stop = float(entry_close) - 2.2 * float(entry_atr)
            bars_held, weak_close_days = 0, 0
            continue

        if in_swing:
            bars_held += 1
            peak_close = max(float(peak_close), float(row.close))
            below_ema20 = row.close < row.ema20 and row.ema5 < row.ema10
            weak_close_days = weak_close_days + 1 if below_ema20 else 0

            hard_stop = float(entry_close) - 2.2 * float(entry_atr)
            trailing_candidate = float(peak_close) - 2.8 * atr
            protective_stop = max(float(protective_stop), hard_stop, trailing_candidate)
            active_stop = protective_stop
            stop_hit = float(row.close) <= active_stop
            profit_protect = (peak_close - float(entry_close) >= 1.5 * float(entry_atr)
                              and peak_close - float(row.close) >= 2.0 * atr)
            trend_break = weak_close_days >= 2 and row.macd < 0
            long_trend_break = row.close < row.ema60
            time_exit = bars_held >= 20 and (row.close < entry_close * 1.03 or snapshot["trend"] < 15)

            sell_reason = None
            if stop_hit:
                sell_reason = "收盘跌破ATR动态保护位（初始止损约2.2倍ATR，盈利后跟踪止盈）"
            elif profit_protect:
                sell_reason = "波段已有浮盈，较阶段高点回撤达到ATR保护阈值"
            elif trend_break:
                sell_reason = "连续两日收于EMA20下方且短均线转弱，趋势确认破坏"
            elif long_trend_break:
                sell_reason = "收盘跌破EMA60，中期趋势破坏"
            elif time_exit:
                sell_reason = "持有达到20个交易日且趋势/收益未改善，执行时间退出"

            if sell_reason:
                marks.append({"date": date, "type": "sell", "label": "卖",
                              "holding_bars": bars_held,
                              "price": round(float(row.high) + atr * 0.25, 3),
                              "close": round(float(row.close), 3),
                              "execution_price": next_open, "execution_date": (
                                  pd.to_datetime(df.iloc[i + 1].date).strftime("%Y-%m-%d") if i + 1 < len(df) else None),
                              "score": snapshot["score"], "signal": "波段退出",
                              "reason": sell_reason})
                in_swing = False
                entry_close = entry_atr = peak_close = protective_stop = None
                bars_held, weak_close_days = 0, 0
    return marks


def pair_swing_trades(markers, visible_sell_dates=None):
    """Pair signals using next-session open as simulated execution, avoiding same-close lookahead."""
    trades, pending_buy = [], None
    for mark in markers:
        if mark.get("type") == "buy":
            pending_buy = mark
        elif mark.get("type") == "sell" and pending_buy is not None:
            buy_price = float(pending_buy.get("execution_price") or 0)
            sell_price = float(mark.get("execution_price") or 0)
            if buy_price > 0 and sell_price > 0:
                ret = (sell_price / buy_price - 1) * 100
                if visible_sell_dates is None or mark.get("date") in visible_sell_dates:
                    trades.append({
                        "buy_date": pending_buy.get("execution_date") or pending_buy.get("date"),
                        "sell_date": mark.get("execution_date") or mark.get("date"),
                        "signal_buy_date": pending_buy.get("date"),
                        "signal_sell_date": mark.get("date"),
                        "buy_price": round(buy_price, 3),
                        "sell_price": round(sell_price, 3),
                        "return_pct": round(ret, 2),
                        "holding_bars": mark.get("holding_bars")
                    })
            pending_buy = None
    returns = [t["return_pct"] for t in trades]
    gains = sum(v for v in returns if v > 0)
    losses = abs(sum(v for v in returns if v < 0))
    equity = np.cumprod([1 + v / 100 for v in returns]) if returns else np.array([])
    peaks = np.maximum.accumulate(np.concatenate(([1.0], equity)))[1:] if len(equity) else np.array([])
    drawdowns = (equity / peaks - 1) * 100 if len(equity) else np.array([])
    holding = [t["holding_bars"] for t in trades if t.get("holding_bars") is not None]
    return {
        "trades": trades,
        "completed_count": len(trades),
        "average_return_pct": round(float(np.mean(returns)), 2) if returns else None,
        "win_rate_pct": round(float(np.mean([v > 0 for v in returns])) * 100, 1) if returns else None,
        "profit_factor": round(gains / losses, 2) if losses > 0 else (None if gains == 0 else "∞"),
        "max_drawdown_pct": round(float(np.min(drawdowns)), 2) if len(drawdowns) else None,
        "average_holding_bars": round(float(np.mean(holding)), 1) if holding else None
    }


def score_market():
    return market_context()

def analyze(code, market_data=None, include_sector=True, allow_history_fallback=True):
    df = calc_indicators(confirmed_daily_bars(get_history(code, allow_fallback=allow_history_fallback)))
    x, p = df.iloc[-1], df.iloc[-2]
    market = market_data if market_data is not None else score_market()
    sector_name = get_stock_sector(code) if include_sector else ""
    sector_score = None
    sector_state = "未获取"
    reasons = []
    if sector_name:
        try:
            sd = calc_indicators(get_sector_history(sector_name))
            sx = sd.iloc[-1]
            sector_score = (8 if sx.close > sx.ema20 else 0) + (5 if sx.ema5 > sx.ema20 else 0)
            sector_score += 4 if sx.close > sd.iloc[-6].close else 0
            market_ret = market.get("return_5d")
            sector_ret = float(sx.close / sd.iloc[-6].close - 1) * 100
            if market_ret is not None and sector_ret > market_ret:
                sector_score += 3
            sector_state = "强势" if sector_score >= 14 else ("一般" if sector_score >= 8 else "偏弱")
        except Exception:
            sector_name = sector_name + "（板块行情暂缺）"
    snapshot = calculate_signal_snapshot(x, p, market, sector_score)
    trend, volume, entry, risk = snapshot["trend"], snapshot["volume"], snapshot["entry"], snapshot["risk"]
    vr, atr_pct = snapshot["vol_ratio"], snapshot["atr_pct"]
    parts, score, signal = snapshot["scores"], snapshot["score"], snapshot["signal"]
    missing, reasons = snapshot["missing"], snapshot["reasons"]
    prev_close = float(p.close)
    change_pct = (float(x.close) / prev_close - 1) * 100 if prev_close else 0
    return {
        "code": code, "name": get_stock_name(code), "sector": sector_name or "行业待获取",
        "date": x.date.strftime("%Y-%m-%d"), "close": round(float(x.close), 2),
        "change_pct": round(change_pct, 2), "score": score, "signal": signal,
        "market_score": market.get("score"), "market_state": market.get("state"),
        "sector_score": sector_score, "sector_state": sector_state,
        "scores": parts, "missing_context": missing,
        "ema20": round(float(x.ema20), 2), "ema60": round(float(x.ema60), 2),
        "rsi": round(float(x.rsi), 1), "vol_ratio": round(vr, 2) if pd.notna(x.vol_ratio) else None,
        "atr_pct": round(atr_pct, 2), "adx": snapshot["adx"],
        "ema20_slope": snapshot["ema20_slope"], "entry_setup": snapshot["entry_setup"],
        "reasons": reasons, "history": df.tail(120)
    }

@app.get("/")
def index():
    return render_template("index.html", defaults=",".join(DEFAULT_CODES))

@app.get("/health")
def health():
    return jsonify({"status": "ok", "service": "a-share-swing-trader", "version": "2.0"})

@app.get("/api/market")
def market_status():
    # Diagnostic endpoint: refresh cached index responses on explicit request.
    if request.args.get("refresh") == "1":
        with CONTEXT_LOCK:
            CONTEXT_CACHE.clear()
        return jsonify(market_context(force=True))
    return jsonify(market_context())

@app.get("/api/scan")
def scan():
    raw = request.args.get("codes", ",".join(DEFAULT_CODES))
    codes = []
    for item in raw.split(","):
        item = item.strip()
        if item:
            try:
                code = normalize_code(item)
                if code not in codes: codes.append(code)
            except ValueError:
                continue
    if not codes:
        return jsonify({"error": "请输入至少一个有效的6位股票代码"}), 400
    if len(codes) > 30:
        return jsonify({"error": "单次最多扫描30只股票"}), 400
    results, errors = [], []
    # Fetch market context once; a missing index feed must not block stock scanning.
    market = market_context()

    def scan_one(code):
        data = analyze(code, market_data=market, include_sector=True, allow_history_fallback=True)
        data.pop("history", None)
        return data

    with ThreadPoolExecutor(max_workers=min(6, len(codes))) as pool:
        future_map = {pool.submit(scan_one, code): code for code in codes}
        for future, code in future_map.items():
            try:
                results.append(future.result(timeout=20))
            except Exception as exc:
                errors.append({"code": code, "name": STOCK_NAMES.get(code, "名称待获取"), "error": str(exc)})
    results.sort(key=lambda z: z["score"], reverse=True)
    return jsonify({"results": results, "errors": errors, "market": market,
                    "updated_at": datetime.now().strftime("%y年%m月%d日 %H:%M:%S")})

@app.get("/api/history/<code>")
def history(code):
    try:
        code = normalize_code(code)
        data = analyze(code)
        data.pop("history")
        # Detect signals over the full 260-bar history so the first visible candle
        # is not incorrectly treated as the beginning of a swing.
        full_df = calc_indicators(confirmed_daily_bars(get_history(code, 260)))
        markers_all = detect_swing_markers(
            full_df, code, get_stock_sector(code),
            {"score": data.get("market_score")},
            data.get("sector_score")
        )
        df = full_df.tail(120).reset_index(drop=True)
        visible_dates = set(df["date"].dt.strftime("%Y-%m-%d"))
        markers = [m for m in markers_all if m["date"] in visible_dates]
        trade_stats = pair_swing_trades(markers_all, visible_dates)
        marker_by_date = {m["date"]: m for m in markers}
        candles = []
        for _, r in df.iterrows():
            candle = {"date": r.date.strftime("%Y-%m-%d"), "open": round(float(r.open), 3),
                      "high": round(float(r.high), 3), "low": round(float(r.low), 3),
                      "close": round(float(r.close), 3), "ema5": round(float(r.ema5), 3),
                      "ema10": round(float(r.ema10), 3), "ema20": round(float(r.ema20), 3),
                      "ema60": round(float(r.ema60), 3), "volume": float(r.volume)}
            if candle["date"] in marker_by_date:
                candle["swing_signal"] = marker_by_date[candle["date"]]
            candles.append(candle)
        return jsonify({"summary": {k:v for k,v in data.items() if k != "history"},
                        "candles": candles, "swing_markers": markers,
                        "swing_trades": trade_stats["trades"],
                        "trade_stats": {k: v for k, v in trade_stats.items() if k != "trades"}})
    except Exception as exc:
        return jsonify({"error": str(exc)}), 502

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
