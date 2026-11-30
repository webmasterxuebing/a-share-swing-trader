import os
import time
import threading
import json
import requests
from datetime import datetime, timedelta
from flask import Flask, jsonify, render_template, request
import pandas as pd
import numpy as np
import akshare as ak

app = Flask(__name__)
CACHE = {}
CACHE_LOCK = threading.Lock()
CACHE_SECONDS = 300

DEFAULT_CODES = ["600519", "000858", "300750", "002594", "601318", "600036", "000333", "002415"]

STOCK_NAMES = {
    "600519": "贵州茅台", "000858": "五粮液", "300750": "宁德时代",
    "002594": "比亚迪", "601318": "中国平安", "600036": "招商银行",
    "000333": "美的集团", "002415": "海康威视"
}
STOCK_NAME_CACHE = {}
STOCK_NAME_LOCK = threading.Lock()

def get_stock_name(code):
    # 先使用本地常用股名称，再动态查询腾讯证券名称接口，支持用户自定义代码
    if code in STOCK_NAMES:
        return STOCK_NAMES[code]
    with STOCK_NAME_LOCK:
        cached = STOCK_NAME_CACHE.get(code)
        if cached:
            return cached
    symbol = market_symbol(code)
    try:
        response = requests.get(
            "https://qt.gtimg.cn/q=" + symbol,
            headers={"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"},
            timeout=(3, 6)
        )
        response.raise_for_status()
        raw = response.content.decode("gbk", errors="replace").strip()
        if "=" in raw:
            payload = raw.split("=", 1)[1].strip().strip('";')
            fields = payload.split("~")
            if len(fields) > 2 and fields[1].strip() and fields[1].strip() != code:
                name = fields[1].strip()
                with STOCK_NAME_LOCK:
                    STOCK_NAME_CACHE[code] = name
                return name
    except Exception:
        pass
    return "名称获取失败"

def normalize_code(code):
    code = str(code).strip().replace(".", "")
    if len(code) != 6 or not code.isdigit():
        raise ValueError("股票代码应为6位数字")
    return code

def market_symbol(code):
    return ("sh" if code.startswith(("6", "9")) else "sz") + code

def get_tencent_history(code, days=260):
    symbol = market_symbol(code)
    url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
    params = {"_var": "kline_dayqfq", "param": f"{symbol},day,,,{max(days, 120)},qfq"}
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
        "Referer": "https://finance.qq.com/",
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Connection": "close"
    }
    response = requests.get(url, params=params, headers=headers, timeout=(5, 15))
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
    parsed = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 6:
            continue
        try:
            parsed.append({
                "date": pd.to_datetime(row[0]),
                "open": float(row[1]), "close": float(row[2]),
                "high": float(row[3]), "low": float(row[4]),
                "volume": float(row[5])
            })
        except (TypeError, ValueError):
            continue
    df = pd.DataFrame(parsed)
    if df.empty:
        raise RuntimeError("腾讯K线数据解析后为空")
    df = df.dropna(subset=["date","open","close","high","low"]).sort_values("date").tail(days).reset_index(drop=True)
    if len(df) < 70:
        raise RuntimeError(f"腾讯历史K线不足70根（仅{len(df)}根）")
    df["source"] = "腾讯历史K线"
    return df

def get_history(code, days=260):
    key = (code, days)
    now = time.time()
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

    # 腾讯接口不可用时，才尝试 AkShare / 东方财富作为备用源
    end = datetime.now().strftime("%Y%m%d")
    start = (datetime.now() - timedelta(days=max(days * 2, 400))).strftime("%Y%m%d")
    for adjust in ("qfq", ""):
        try:
            df = ak.stock_zh_a_hist(symbol=code, period="daily", start_date=start,
                                    end_date=end, adjust=adjust)
            if df is None or df.empty:
                raise RuntimeError("返回空数据")
            df = df.rename(columns={
                "日期":"date", "开盘":"open", "收盘":"close", "最高":"high", "最低":"low",
                "成交量":"volume", "成交额":"amount", "振幅":"amplitude",
                "涨跌幅":"pct_change", "涨跌额":"change", "换手率":"turnover"
            })
            needed = ["date","open","close","high","low","volume"]
            if not all(c in df.columns for c in needed):
                raise RuntimeError("行情字段不完整")
            for col in ["open","close","high","low","volume","amount","pct_change","turnover"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")
            df["date"] = pd.to_datetime(df["date"])
            df = df.dropna(subset=["date","open","close","high","low"]).sort_values("date").tail(days).reset_index(drop=True)
            if len(df) < 70:
                raise RuntimeError(f"有效历史K线不足70根（仅{len(df)}根）")
            df["source"] = "AkShare备用源"
            with CACHE_LOCK:
                CACHE[key] = {"time": now, "data": df.copy()}
            return df
        except Exception as exc:
            errors.append(f"AkShare({adjust or '不复权'})：{exc}")
    raise RuntimeError(f"获取 {code} 行情失败；" + "；".join(errors))

def calc_indicators(df):
    d = df.copy()
    for n in [5,10,20,60]:
        d[f"ema{n}"] = d["close"].ewm(span=n, adjust=False).mean()
    d["dif"] = d["close"].ewm(span=12, adjust=False).mean() - d["close"].ewm(span=26, adjust=False).mean()
    d["dea"] = d["dif"].ewm(span=9, adjust=False).mean()
    d["macd"] = (d["dif"] - d["dea"]) * 2
    delta = d["close"].diff()
    gain = delta.clip(lower=0).rolling(14).mean()
    loss = (-delta.clip(upper=0)).rolling(14).mean()
    rs = gain / loss.replace(0, np.nan)
    d["rsi"] = (100 - 100 / (1 + rs)).fillna(50)
    prev = d["close"].shift(1)
    tr = pd.concat([(d["high"]-d["low"]), (d["high"]-prev).abs(), (d["low"]-prev).abs()], axis=1).max(axis=1)
    d["atr"] = tr.rolling(14).mean()
    d["vol_ma20"] = d["volume"].rolling(20).mean()
    d["vol_ratio"] = d["volume"] / d["vol_ma20"].replace(0, np.nan)
    d["high20"] = d["high"].shift(1).rolling(20).max()
    return d

def analyze(code):
    df = calc_indicators(get_history(code))
    x, p = df.iloc[-1], df.iloc[-2]
    score = 0
    reasons = []
    if x.ema5 > x.ema10 > x.ema20:
        score += 25; reasons.append("短期均线多头排列")
    elif x.ema5 > x.ema10:
        score += 12; reasons.append("短均线转强")
    if x.close > x.ema20:
        score += 15; reasons.append("收盘站上EMA20")
    if x.close > x.ema60:
        score += 10; reasons.append("中期趋势偏强")
    if x.macd > 0 and x.dif > x.dea:
        score += 15; reasons.append("MACD多头")
    if 45 <= x.rsi <= 68:
        score += 10; reasons.append("RSI处于相对健康区间")
    elif 35 <= x.rsi < 45:
        score += 5; reasons.append("RSI低位修复")
    if pd.notna(x.vol_ratio) and x.vol_ratio >= 1.3:
        score += 10; reasons.append("成交量放大")
    if pd.notna(x.high20) and x.close > x.high20:
        score += 15; reasons.append("收盘突破20日高点")
    if x.rsi > 75:
        score -= 12; reasons.append("RSI偏热，谨防追高")
    if x.close < x.ema20:
        score -= 10; reasons.append("跌破EMA20")
    score = int(max(0, min(100, score)))
    if x.close > x.ema20 and x.ema5 > x.ema10 and score >= 70:
        signal = "关注买入"
    elif x.close < x.ema20 and x.macd < 0:
        signal = "减仓/观望"
    elif score >= 55:
        signal = "等待回踩"
    else:
        signal = "暂不介入"
    prev_close = float(p.close)
    change_pct = (float(x.close) / prev_close - 1) * 100 if prev_close else 0
    return {
        "code": code, "name": get_stock_name(code), "date": x.date.strftime("%Y-%m-%d"), "close": round(float(x.close),2),
        "change_pct": round(change_pct,2), "score": score, "signal": signal,
        "ema20": round(float(x.ema20),2), "ema60": round(float(x.ema60),2),
        "rsi": round(float(x.rsi),1), "vol_ratio": round(float(x.vol_ratio),2) if pd.notna(x.vol_ratio) else None,
        "reasons": reasons, "history": df.tail(120)
    }

@app.get("/")
def index():
    return render_template("index.html", defaults=",".join(DEFAULT_CODES))

@app.get("/health")
def health():
    return jsonify({"status":"ok","service":"a-share-swing-trader"})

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
        return jsonify({"error":"请输入至少一个有效的6位股票代码"}), 400
    if len(codes) > 30:
        return jsonify({"error":"单次最多扫描30只股票"}), 400
    results, errors = [], []
    for code in codes:
        try:
            data = analyze(code)
            data.pop("history", None)
            results.append(data)
        except Exception as exc:
            errors.append({"code":code,"name":get_stock_name(code),"error":str(exc)})
    results.sort(key=lambda z:z["score"], reverse=True)
    return jsonify({"results":results,"errors":errors,"updated_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S")})

@app.get("/api/history/<code>")
def history(code):
    try:
        code = normalize_code(code)
        data = analyze(code)
        df = data.pop("history")
        candles = []
        for _, r in df.iterrows():
            candles.append({
                "date":r.date.strftime("%Y-%m-%d"), "open":round(float(r.open),3),
                "high":round(float(r.high),3), "low":round(float(r.low),3),
                "close":round(float(r.close),3), "ema5":round(float(r.ema5),3),
                "ema10":round(float(r.ema10),3), "ema20":round(float(r.ema20),3),
                "ema60":round(float(r.ema60),3), "volume":float(r.volume)
            })
        return jsonify({"summary":data,"candles":candles})
    except Exception as exc:
        return jsonify({"error":str(exc)}), 502

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
