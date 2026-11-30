# A股波段狙击手

独立于日内做T项目的A股波段分析Web应用，面向约3–20个交易日的观察周期。

## 功能
- 输入最多30只A股代码进行批量扫描
- EMA5/10/20/60、MACD、RSI(14)、ATR、20日均量比、20日新高等指标
- 输出0–100综合评分和“关注买入 / 等待回踩 / 减仓/观望 / 暂不介入”提示
- 个股日K线与EMA均线图
- /health 健康检查接口

## 本地运行
```bash
python -m pip install -r requirements.txt
python app.py
```
打开 http://127.0.0.1:10000

## Render
- Runtime: Python
- Build command: `pip install -r requirements.txt`
- Start command: `gunicorn app:app --bind 0.0.0.0:$PORT --workers 1 --threads 4 --timeout 120`

## 数据和风险说明
行情通过 AkShare 对公开A股日线数据接口进行请求，可能受上游接口变化、限流和部署地区网络影响。当前版本不含自动下单、实时行情、完整历史回测、涨跌停/停牌成交模拟。指标提示仅用于研究，不构成投资建议；请以券商行情和实际交易规则为准。
