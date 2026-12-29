#!/usr/bin/env python3
"""QDII 通道比价哨兵 — 数据抓取 + 页面生成（列表 + 详情，单文件 hash 路由）。

数据源（均为公开可访问、无需登录）：
- 场内市价/成交额：新浪行情 hq.sinajs.cn；历史日收盘价：新浪 K 线接口
- 净值（最新与历史）/申购状态：东方财富 api.fund.eastmoney.com/f10/lsjz
- 交易状态/单日累计购买上限/购买手续费/规模：天天基金基金页 fund.eastmoney.com/{code}.html
  （限额与费率是天天基金渠道口径，不同渠道可能不同，页面已标注）

合规口径：
- 不做盘中估值。当前溢价率 = 市价 / 最新公布净值 - 1，净值日期随表标注，
  QDII 净值公布滞后（T+1/T+2），溢价含时点错位，页脚写明。
- 历史溢价率（详情页走势）= 当日收盘价 / 当日净值 - 1。净值是事后公布的，
  这是事后口径，不是当时盘中可知的溢价，详情页显著标注。
- 只陈列事实，不出现推荐/最优等投顾表述。

用法：
  python3 fetch_data.py                          # 抓取，生成 data.json + index.html（热力数字版，正式版）
  python3 fetch_data.py --from-json              # 不抓取，用现有 data.json 重生成 index.html（热力版）
  python3 fetch_data.py --variant dot            # 抓取，生成 data.json + index-dot.html（点阵刻度版，历史变体）
  python3 fetch_data.py --variant dot --from-json
                                                 # 不抓取，用现有 data.json 生成 index-dot.html（历史变体）
热力数字版已定版为正式版（index.html，index-heatmap.html 同内容保留旧链接）；
点阵版为历史变体（index-dot.html），不随仓库发布，本地可生成。
详情页路由：#/513100（hash 路由，后退键回列表）
"""
import argparse
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests

CST = timezone(timedelta(hours=8))
HERE = Path(__file__).resolve().parent
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

# 精选标的池：同一指数、人民币份额；场外只列 A 类（C 类限额通常相近，未逐一核对）。
# 排除：纳指科技/生物科技、标普等权重/油气/消费等不同指数。
UNIVERSE = [
    # (指数, 通道, 代码, 展示名)
    ("纳斯达克100", "场内", "513100", "纳指ETF国泰"),
    ("纳斯达克100", "场内", "159941", "纳指ETF广发"),
    ("纳斯达克100", "场内", "513300", "纳斯达克ETF华夏"),
    ("纳斯达克100", "场内", "159632", "纳斯达克ETF华安"),
    ("纳斯达克100", "场内", "513390", "纳指100ETF博时"),
    ("纳斯达克100", "场内", "159501", "纳指ETF嘉实"),
    ("纳斯达克100", "场内", "513110", "纳指ETF华泰柏瑞"),
    ("纳斯达克100", "场内", "159513", "纳斯达克100ETF大成"),
    ("纳斯达克100", "场内", "159659", "纳斯达克100ETF招商"),
    ("纳斯达克100", "场内", "159660", "纳指ETF汇添富"),
    ("纳斯达克100", "场内", "159696", "纳指ETF易方达"),
    ("纳斯达克100", "场内", "513870", "纳指ETF富国"),
    ("纳斯达克100", "both", "160213", "国泰纳斯达克100指数 LOF"),
    ("纳斯达克100", "both", "161130", "易方达纳斯达克100联接A LOF"),
    ("纳斯达克100", "场外", "270042", "广发纳指100联接A"),
    ("纳斯达克100", "场外", "040046", "华安纳斯达克100联接A"),
    ("纳斯达克100", "场外", "000834", "大成纳斯达克100联接A"),
    ("纳斯达克100", "场外", "539001", "建信纳斯达克100指数A"),
    ("纳斯达克100", "场外", "015299", "华夏纳斯达克100联接A"),
    ("纳斯达克100", "场外", "016055", "博时纳斯达克100联接A"),
    ("纳斯达克100", "场外", "016452", "南方纳斯达克100指数A"),
    ("纳斯达克100", "场外", "016532", "嘉实纳斯达克100联接A"),
    ("纳斯达克100", "场外", "018043", "天弘纳斯达克100指数A"),
    ("纳斯达克100", "场外", "018966", "汇添富纳斯达克100联接A"),
    ("纳斯达克100", "场外", "019172", "摩根纳斯达克100指数A"),
    ("纳斯达克100", "场外", "019441", "万家纳斯达克100指数A"),
    ("纳斯达克100", "场外", "019524", "华泰柏瑞纳斯达克100联接A"),
    ("纳斯达克100", "场外", "019547", "招商纳斯达克100联接A"),
    ("纳斯达克100", "场外", "019736", "宝盈纳斯达克100指数A"),
    ("标普500", "场内", "513500", "标普500ETF博时"),
    ("标普500", "场内", "513650", "标普500ETF南方"),
    ("标普500", "场内", "159612", "标普500ETF国泰"),
    ("标普500", "场内", "159655", "标普500ETF华夏"),
    ("标普500", "both", "161125", "易方达标普500指数A LOF"),
    ("标普500", "场外", "050025", "博时标普500联接A"),
    ("标普500", "场外", "017028", "国泰标普500联接A"),
    ("标普500", "场外", "017641", "摩根标普500指数A"),
    ("标普500", "场外", "018064", "华夏标普500联接A"),
    ("标普500", "场外", "007721", "天弘标普500发起A（FOF）"),
]

PREMIUM_DAYS = 60   # 场内详情：近 60 个交易日事后溢价
NAV_DAYS = 30       # 场外详情：近 30 个净值日走势


def get(url, **kw):
    for attempt in range(3):
        try:
            r = requests.get(url, timeout=20, headers={**HEADERS, **kw.pop("headers", {})}, **kw)
            if r.status_code == 200:
                return r
        except requests.RequestException:
            pass
        time.sleep(1 + attempt)
    return None


def sina_prefix(code):
    return "sh" if code[0] in "56" else "sz"


def fetch_quotes(codes):
    """新浪行情：市价、成交额、行情日期时间。一次请求全部场内代码。"""
    lst = ",".join(sina_prefix(c) + c for c in codes)
    r = get(f"https://hq.sinajs.cn/list={lst}",
            headers={"Referer": "https://finance.sina.com.cn"})
    out = {}
    if not r:
        return out
    text = r.content.decode("gb18030", errors="ignore")
    for m in re.finditer(r'hq_str_(?:sh|sz)(\d+)="([^"]*)"', text):
        f = m.group(2).split(",")
        if len(f) < 32 or not f[3]:
            continue
        out[m.group(1)] = {
            "price": float(f[3]),
            "amount_yi": round(float(f[9]) / 1e8, 2),
            "quote_date": f[30],
            "quote_time": f[31],
        }
    return out


def fetch_nav_history(code, pages):
    """东方财富历史净值（每页 20 条，分页抓取）。返回按日期降序的列表。"""
    rows = []
    for pi in range(1, pages + 1):
        r = get("https://api.fund.eastmoney.com/f10/lsjz",
                headers={"Referer": "https://fundf10.eastmoney.com/"},
                params={"fundCode": code, "pageIndex": str(pi), "pageSize": "20"})
        if not r:
            break
        try:
            batch = r.json()["Data"]["LSJZList"]
        except (ValueError, KeyError, TypeError):
            break
        if not batch:
            break
        rows.extend(batch)
    out = []
    for row in rows:
        try:
            out.append({"date": row["FSRQ"], "nav": float(row["DWJZ"]),
                        "sgzt": row.get("SGZT"), "shzt": row.get("SHZT")})
        except (ValueError, KeyError, TypeError):
            continue
    return out


def fetch_kline(code, datalen=90):
    """新浪日 K 线收盘价：{日期: 收盘价}。无数据（如 160213）返回 {}。"""
    r = get("https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
            "CN_MarketData.getKLineData",
            headers={"Referer": "https://finance.sina.com.cn"},
            params={"symbol": sina_prefix(code) + code, "scale": "240",
                    "ma": "no", "datalen": str(datalen)})
    if not r:
        return {}
    try:
        data = r.json() or []
        return {x["day"]: float(x["close"]) for x in data}
    except (ValueError, KeyError, TypeError):
        return {}


def fetch_fund_page(code):
    """天天基金基金页：交易状态、单日累计购买上限、购买手续费、规模。"""
    r = get(f"https://fund.eastmoney.com/{code}.html")
    if not r:
        return {}
    t = r.content.decode("utf-8", errors="ignore")
    plain = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", t))
    out = {}
    m = re.search(r"交易状态：\s*(\S+?)(?:\s*\(|\s+开放|\s+暂停赎回)", plain)
    if m:
        out["trade_status"] = m.group(1)
    m = re.search(r"单日累计购买上限\s*([\d,.]+)\s*元", plain)
    if m:
        out["daily_limit_yuan"] = float(m.group(1).replace(",", ""))
    m = re.search(r"购买手续费：\s*([\d.]+)%\s*(?:&nbsp;\s*)?([\d.]+)%", plain)
    if m:
        out["fee_orig_pct"] = float(m.group(1))
        out["fee_disc_pct"] = float(m.group(2))
    m = re.search(r"规\s*模\s*：\s*([\d,.]+)亿元（([\d-]+)）", plain)
    if m:
        out["scale_yi"] = float(m.group(1).replace(",", ""))
        out["scale_date"] = m.group(2)
    return out


def build_hist(channel, nav_hist, kline):
    """详情页历史序列。场内：近60日事后溢价（当日收盘/当日净值-1）；
    场外或无K线：近30日净值。"""
    if channel in ("场内", "both") and kline:
        nav_by_date = {x["date"]: x["nav"] for x in nav_hist}
        pairs = [(d, round((c / nav_by_date[d] - 1) * 100, 2))
                 for d, c in sorted(kline.items()) if d in nav_by_date]
        pairs = pairs[-PREMIUM_DAYS:]
        if pairs:
            return {"kind": "premium",
                    "dates": [d for d, _ in pairs],
                    "values": [v for _, v in pairs]}
    pairs = [(x["date"], x["nav"]) for x in reversed(nav_hist[:NAV_DAYS])]
    if pairs:
        return {"kind": "nav",
                "dates": [d for d, _ in pairs],
                "values": [v for _, v in pairs]}
    return None


def fetch_one(item, quotes):
    index, channel, code, name = item
    row = {"index": index, "channel": channel, "code": code, "name": name}
    pages = 4 if channel in ("场内", "both") else 2
    nav_hist = fetch_nav_history(code, pages)
    if nav_hist:
        latest = nav_hist[0]
        row.update({"nav": latest["nav"], "nav_date": latest["date"],
                    "sgzt": latest["sgzt"], "shzt": latest["shzt"]})
    row.update(fetch_fund_page(code))
    kline = fetch_kline(code) if channel in ("场内", "both") else {}
    if channel in ("场内", "both"):
        row.update(quotes.get(code, {}))
        if row.get("price") and row.get("nav"):
            row["premium_pct"] = round((row["price"] / row["nav"] - 1) * 100, 2)
    hist = build_hist(channel, nav_hist, kline)
    if hist:
        row["hist"] = hist
    print(index, channel, code, name,
          "price", row.get("price"), "nav", row.get("nav"), row.get("nav_date"),
          "premium", row.get("premium_pct"), "status", row.get("trade_status"),
          "limit", row.get("daily_limit_yuan"), "fee", row.get("fee_disc_pct"),
          "scale", row.get("scale_yi"),
          "hist", (hist["kind"], len(hist["values"])) if hist else None, flush=True)
    return row


def validate_rows(rows):
    """抓取完整性护栏：关键字段大面积缺失时拒绝写入并以非零码退出，
    避免自动更新把残缺/坏数据提交上线（旧数据保留不动）。
    阈值按当前标的池标定：净值 39/39、场内溢价 18/19（160213 新浪无报价）、
    场外交易状态 23/23、历史序列 39/39 为正常水平。"""
    on = [r for r in rows if r["channel"] in ("场内", "both")]
    off = [r for r in rows if r["channel"] in ("场外", "both")]
    checks = [
        ("总行数", len(rows), len(UNIVERSE)),
        ("净值", sum(1 for r in rows if r.get("nav") is not None), len(rows) - 2),
        ("场内溢价", sum(1 for r in on if r.get("premium_pct") is not None), len(on) - 2),
        ("场外交易状态", sum(1 for r in off if r.get("trade_status")), len(off) - 3),
        ("历史序列", sum(1 for r in rows if r.get("hist")), len(rows) - 4),
    ]
    problems = [f"{name} {got} < {need}" for name, got, need in checks if got < need]
    if problems:
        raise SystemExit("数据校验失败，拒绝写入（保留旧数据）：" + "；".join(problems))


def main():
    ap = argparse.ArgumentParser(description="QDII 通道比价哨兵：抓取 + 页面生成")
    ap.add_argument("--variant", choices=["dot", "heatmap"], default="heatmap",
                    help="heatmap=热力数字版 index.html（默认，正式版）；dot=点阵刻度版 index-dot.html（历史变体）")
    ap.add_argument("--from-json", action="store_true",
                    help="不抓取，用现有 data.json 重新生成页面")
    args = ap.parse_args()
    # 热力版为正式版 index.html，index-heatmap.html 写同内容保留旧链接；
    # 点阵版为历史变体 index-dot.html。
    out_names = (["index.html", "index-heatmap.html"]
                 if args.variant == "heatmap" else ["index-dot.html"])
    if args.from_json:
        data = json.loads((HERE / "data.json").read_text(encoding="utf-8"))
        page = render_html(data, args.variant)
        for out_name in out_names:
            (HERE / out_name).write_text(page, encoding="utf-8")
        print(f"written {' + '.join(out_names)} ({args.variant}) from data.json generated at",
              data["generated_at"])
        return
    now = datetime.now(CST)
    on_codes = [c for _, ch, c, _ in UNIVERSE if ch in ("场内", "both")]
    quotes = fetch_quotes(on_codes)
    with ThreadPoolExecutor(max_workers=8) as ex:
        rows = list(ex.map(lambda item: fetch_one(item, quotes), UNIVERSE))
    validate_rows(rows)

    data = {
        "generated_at": now.strftime("%Y-%m-%d %H:%M:%S"),
        "timezone": "Asia/Shanghai",
        "sources": {
            "price": "新浪行情 hq.sinajs.cn",
            "kline": "新浪日K线 CN_MarketData.getKLineData（历史收盘价）",
            "nav": "东方财富 api.fund.eastmoney.com/f10/lsjz（公布净值，含历史）",
            "status_limit_fee_scale": "天天基金 fund.eastmoney.com 基金页（渠道口径）",
        },
        "notes": [
            "当前溢价率 = 市价 / 最新公布净值 - 1；QDII 净值公布滞后，含时点错位，不是盘中估值。",
            "历史溢价率 = 当日收盘价 / 当日净值 - 1；净值事后公布，为事后口径，不是当时盘中可知的溢价。",
            "单日上限与申购费为天天基金渠道口径，直销及其他代销渠道可能不同。",
            "场外只列人民币 A 类份额；LOF 场内外均可交易，两张表都列。暂停申购的单日上限不显示。",
        ],
        "rows": rows,
    }
    page = render_html(data, args.variant)
    if len(page.encode("utf-8")) < 30000:
        raise SystemExit(f"生成页面异常小（{len(page.encode('utf-8'))} 字节），拒绝写入（保留旧数据）")
    (HERE / "data.json").write_text(
        json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    for out_name in out_names:
        (HERE / out_name).write_text(page, encoding="utf-8")
    print(f"written data.json + {' + '.join(out_names)} ({args.variant}) at",
          data["generated_at"])


def fmt(v, nd=2):
    return "—" if v is None else f"{v:.{nd}f}"


def render_html(data, variant="heatmap"):
    heat = variant == "heatmap"
    rows = data["rows"]
    quote_dates = sorted({r["quote_date"] for r in rows if r.get("quote_date")})
    nav_dates = sorted({r["nav_date"] for r in rows if r.get("nav_date")})
    qd = quote_dates[-1] if quote_dates else "—"
    nd = nav_dates[-1] if nav_dates else "—"

    # 点阵刻度：只有细刻度线 + 一个实心点，点的位置即数值（非长条）。
    # 场内溢价 0–25% 线性，超出钳制在端点；场外上限平方根缩放、1000 元满格。
    PREM_TICKS = [0, 5, 10, 15, 20, 25]
    LIM_TICKS = [0, 10, 100, 1000]

    def prem_pos(p):
        return min(max(p, 0), 25) / 25

    def lim_pos(lim):
        return (min(max(lim, 0), 1000) / 1000) ** 0.5

    # 热力数字版：颜色只出现在关键数字的底色小块上，分 5 档。
    # 场内溢价在 0–25% 量程内分档（t=溢价/25），红越深溢价越高；
    # 场外上限按平方根缩放到 0–1000 元后分档，灰越深上限越高。
    # 底色为实色、两模式共用同一套档位色，文字色逐档固定并已验对比度。
    def heat_prem_band(p):
        t = min(max(p, 0), 25) / 25
        return 1 + sum(t > x for x in (0.2, 0.4, 0.6, 0.8))

    def heat_lim_band(lim):
        t = lim_pos(lim)
        return 1 + sum(t > x for x in (0.1, 0.3162, 0.5477, 0.7746))

    def prem_html(p):
        """溢价数字：正数不带 + 号，负数（折价）保留 − 号；% 缩小。"""
        sign = "−" if p < 0 else ""
        return f'{sign}{abs(p):.2f}<small class="pct">%</small>'

    def spark_html(r):
        """列表微型走势图（720px 以上显示）：场内/LOF 为近60日事后溢价，
        场外为近30日净值；每只按自身区间归一化，只看形态不比绝对值。"""
        hist = r.get("hist") or {}
        v = hist.get("values") or []
        if len(v) < 2:
            return '<span class="spark"></span>'
        lo, hi = min(v), max(v)
        if hi == lo:
            hi, lo = hi + 1, lo - 1
        W, H, P = 96, 28, 3
        pts = " ".join(
            f"{1 + (W - 3) * i / (len(v) - 1):.0f},"
            f"{P + (H - 2 * P) * (1 - (x - lo) / (hi - lo)):.0f}"
            for i, x in enumerate(v))
        ex = W - 2
        ey = P + (H - 2 * P) * (1 - (v[-1] - lo) / (hi - lo))
        return (f'<span class="spark" aria-hidden="true">'
                f'<svg viewBox="0 0 {W} {H}"><polyline points="{pts}"/>'
                f'<circle cx="{ex}" cy="{ey:.1f}" r="2.2"/></svg></span>')

    def summary_html(index):
        """指数事实摘要（仅热力版）：中位、最低、未暂停只数、上限最高。"""
        on = [r for r in rows if r["index"] == index
              and r["channel"] in ("场内", "both") and r.get("premium_pct") is not None]
        off = [r for r in rows if r["index"] == index
               and r["channel"] in ("场外", "both")]
        opened = [r for r in off
                  if not (r.get("trade_status") or "").startswith("暂停")]
        parts = []
        if on:
            vals = sorted(r["premium_pct"] for r in on)
            m = len(vals) // 2
            med = vals[m] if len(vals) % 2 else (vals[m - 1] + vals[m]) / 2
            low = min(on, key=lambda r: r["premium_pct"])
            parts.append(f'场内溢价中位 <b class="num">{prem_html(med)}</b>')
            parts.append(f'溢价最低 {low["name"]} <span class="num">{low["code"]}</span>'
                         f' <b class="num">{prem_html(low["premium_pct"])}</b>')
        parts.append(f'场外未暂停 <b class="num">{len(opened)}</b> 只')
        lims = [r["daily_limit_yuan"] for r in opened if r.get("daily_limit_yuan")]
        if lims:
            top = max(lims)
            top_s = f"{top:,.0f}" if top >= 1 else f"{top:g}"
            parts.append(f'上限最高 <b class="num">{top_s} 元/日</b>')
        else:
            parts.append('上限最高 <b class="num">—</b>')
        return '<p class="summary">' + ' · '.join(parts) + '</p>'

    def scale_html(kind, value):
        """一行刻度：value 为 None 时只画刻度线、不画点（如暂停申购）。"""
        if kind == "prem":
            ticks = "".join(
                f'<i class="tick" style="--p:{prem_pos(t):.4f}"></i>'
                for t in PREM_TICKS)
            dot = "" if value is None else (
                f'<i class="dot" style="--p:{prem_pos(value):.4f}"></i>')
        else:
            ticks = "".join(
                f'<i class="tick" style="--p:{lim_pos(t):.4f}"></i>'
                for t in LIM_TICKS)
            dot = "" if value is None else (
                f'<i class="dot" style="--p:{lim_pos(value):.4f}"></i>')
        return f'<span class="scale">{ticks}{dot}</span>'

    def axis_html(kind):
        if kind == "prem":
            labs = [(prem_pos(t), f"{t}%" if t == 25 else str(t))
                    for t in PREM_TICKS]
        else:
            labs = [(lim_pos(t), f"{t}元" if t == 1000 else str(t))
                    for t in LIM_TICKS]
        out = ""
        for i, (p, s) in enumerate(labs):
            cls = "ax first" if i == 0 else "ax last" if i == len(labs) - 1 else "ax"
            out += f'<span class="{cls}" style="--p:{p:.4f}">{s}</span>'
        return f'<span class="axis num">{out}</span>'

    def on_rows(index):
        rs = [r for r in rows if r["index"] == index and r["channel"] in ("场内", "both") and r.get("price")]
        rs.sort(key=lambda r: (r.get("premium_pct") is None, r.get("premium_pct") or 0))
        out = ""
        for r in rs:
            p = r.get("premium_pct")
            p_s = "—" if p is None else prem_html(p)
            if heat and p is not None:
                big = f'<span class="big chip hp{heat_prem_band(p)}">{p_s}</span>'
            else:
                big = f'<span class="big">{p_s}</span>'
            out += (
                f'<a class="row" href="#/{r["code"]}">'
                f'<span class="r1"><span class="nm">{r["name"]}</span>'
                f'{big}<span class="chev">›</span></span>'
                f'<span class="cell c-code num">{r["code"]}</span>'
                f'<span class="cell c-price num">{fmt(r.get("price"), 3)}</span>'
                f'<span class="cell c-nav num">{fmt(r.get("nav"), 4)}</span>'
                f'<span class="cell c-amt num">{fmt(r.get("amount_yi"))}亿</span>'
                f'{spark_html(r)}'
                f'<span class="r2 num">{r["code"]} · 市价 {fmt(r.get("price"), 3)}'
                f' · 净值 {fmt(r.get("nav"), 4)} · 成交 {fmt(r.get("amount_yi"))}亿</span>'
                f'{"" if heat else scale_html("prem", p)}</a>')
        return out

    def off_rows(index):
        rs = [r for r in rows if r["index"] == index and r["channel"] in ("场外", "both")]

        def key(r):
            lim = r.get("daily_limit_yuan")
            paused = 1 if (r.get("trade_status") or "").startswith("暂停") else 0
            return (paused, -(lim if lim is not None else -1))

        rs.sort(key=key)
        out = ""
        for r in rs:
            status = r.get("trade_status") or r.get("sgzt") or "—"
            paused = status.startswith("暂停")
            lim = r.get("daily_limit_yuan")
            if paused:
                big = '<span class="big paused-num">暂停申购</span>'
            elif lim is None or lim == 0:
                big = '<span class="big">—</span>'
            else:
                lim_s = f"{lim:,.0f}" if lim >= 1 else f"{lim:g}"
                chip = f' chip hl{heat_lim_band(lim)}' if heat else ''
                big = f'<span class="big num{chip}">{lim_s}<small> 元/日</small></span>'
            fee = r.get("fee_disc_pct")
            fee_s = "—" if fee is None else f"{fee:.2f}%"
            meta = f'{r["code"]} · 净值 {fmt(r.get("nav"), 4)} · 申购费 {fee_s}'
            if not paused:
                meta += f' · {status}'
            cls = "row dim" if paused else "row"
            dot_val = None if (paused or lim is None or lim == 0) else lim
            out += (
                f'<a class="{cls}" href="#/{r["code"]}">'
                f'<span class="r1"><span class="nm">{r["name"]}</span>'
                f'{big}<span class="chev">›</span></span>'
                f'<span class="cell c-code num">{r["code"]}</span>'
                f'<span class="cell c-nav num">{fmt(r.get("nav"), 4)}</span>'
                f'<span class="cell c-fee num">{fee_s}</span>'
                f'{spark_html(r)}'
                f'<span class="r2 num">{meta}</span>'
                f'{"" if heat else scale_html("lim", dot_val)}</a>')
        return out

    sections = ""
    for index in ["纳斯达克100", "标普500"]:
        summary = summary_html(index) if heat else ""
        sections += (
            f'<section><h2>{index}</h2>{summary}'
            f'<div class="channels">'
            f'<div class="channel"><div class="chan"><div class="chan-top">'
            f'<span>场内 · 付溢价</span>'
            f'<span class="col-lab">溢价率</span></div>'
            f'<div class="colheads on-heads"><span>名称</span><span>代码</span>'
            f'<span>市价</span><span>净值</span><span class="h-amt">成交额</span>'
            f'<span class="h-spark">走势</span>'
            f'<span>溢价率</span><span></span></div>'
            f'{"" if heat else axis_html("prem")}</div>'
            f'<div class="rows rows-on">{on_rows(index)}</div></div>'
            f'<div class="channel"><div class="chan"><div class="chan-top">'
            f'<span>场外 · 限额度</span>'
            f'<span class="col-lab">单日上限</span></div>'
            f'<div class="colheads off-heads"><span>名称</span><span>代码</span>'
            f'<span>净值</span><span class="h-fee">申购费</span>'
            f'<span class="h-spark">走势</span>'
            f'<span>单日上限</span><span></span></div>'
            f'{"" if heat else axis_html("lim")}</div>'
            f'<div class="rows rows-off">{off_rows(index)}</div></div>'
            f'</div></section>')

    embedded = json.dumps(
        {"generated_at": data["generated_at"], "rows": rows},
        ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")

    html = r"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" media="(prefers-color-scheme: light)" content="#ffffff">
<meta name="theme-color" media="(prefers-color-scheme: dark)" content="#000000">
<title>QDII 通道比价</title>
<style>
:root{
  --bg:#fff;--fg:#000;--muted-fg:#737373;--border:#e5e5e5;--hover:#fafafa;
  --motion:180ms;--ease:cubic-bezier(0.16,1,0.3,1);
  --font-sans:-apple-system,"PingFang SC","Hiragino Sans GB","Microsoft YaHei",system-ui,sans-serif;
  --font-mono:ui-monospace,SFMono-Regular,Menlo,Consolas,"PingFang SC",monospace;
  color-scheme:light;
}
@media(prefers-color-scheme:dark){:root{
  --bg:#000;--fg:#fff;--muted-fg:#a3a3a3;--border:#262626;--hover:#0d0d0d;
  color-scheme:dark;
}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);
  font:16px/1.6 var(--font-sans);-webkit-font-smoothing:antialiased}
main{max-width:680px;margin:0 auto;padding:32px 20px 44px}
h1{font-size:23px;line-height:1.2;margin:0 0 6px;font-weight:600}
.sub{color:var(--muted-fg);font-size:14.5px}
.num{font-family:var(--font-mono);font-variant-numeric:tabular-nums}
section{margin-top:40px}
h2{font-size:18px;font-weight:600;margin:0}
.chan{position:sticky;top:0;z-index:2;padding:12px 0 8px;background:var(--bg);
  border-bottom:1px solid var(--border);font-size:15px;font-weight:500;
  color:var(--muted-fg)}
.chan-top{display:flex;flex-wrap:wrap;align-items:baseline}
.cell,.colheads,.spark{display:none}
.spark{color:var(--fg);line-height:0}
.row.dim .spark{color:var(--muted-fg);opacity:.75}
.spark svg{display:block;width:64px;height:auto}
.spark polyline{fill:none;stroke:currentColor;stroke-width:1.4;
  stroke-linejoin:round;stroke-linecap:round}
.spark circle{fill:currentColor}
.col-lab{margin-left:auto;padding-right:24px;font-size:13px;font-weight:400;
  letter-spacing:.08em}
.row{display:block;padding:15px 0;color:inherit;text-decoration:none;
  border-bottom:1px solid var(--border);-webkit-tap-highlight-color:transparent;
  transition:opacity var(--motion) var(--ease)}
.row:active{opacity:.55}
.r1{display:flex;align-items:baseline;gap:12px}
.nm{flex:1;min-width:0;font-weight:500;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.big{font-family:var(--font-mono);font-variant-numeric:tabular-nums;
  font-size:21.5px;font-weight:700;letter-spacing:-.01em;white-space:nowrap;
  line-height:1.25}
.big small{font-size:13px;font-weight:400;color:var(--muted-fg)}
.pct{font-size:.62em;font-weight:700;margin-left:1px}
.big .pct,.hero-num .pct{color:inherit}
.paused-num{font-family:var(--font-sans);font-size:15.5px;font-weight:500;
  color:var(--muted-fg)}
.chev{color:var(--muted-fg);font-size:17px;line-height:1}
.r2{display:block;color:var(--muted-fg);font-size:14px;margin-top:3px;
  overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.row.dim .nm{color:var(--muted-fg)}
__HEAT_CSS__
.axis{display:block;flex-basis:100%;position:relative;height:18px;margin-top:3px;
  font-size:12.5px;font-weight:400;color:var(--muted-fg)}
.axis .ax{position:absolute;top:0;white-space:nowrap;
  left:calc(4px + (100% - 8px)*var(--p));transform:translateX(-50%)}
.axis .ax.first{transform:none}
.axis .ax.last{transform:translateX(-100%)}
.scale{display:block;position:relative;height:14px;margin-top:7px}
.scale::before{content:"";position:absolute;left:4px;right:4px;top:50%;
  height:1px;background:var(--border)}
.scale .tick{position:absolute;top:50%;width:1px;height:5px;
  background:var(--muted-fg);opacity:.55;
  left:calc(4px + (100% - 8px)*var(--p));transform:translate(-.5px,-50%)}
.scale .dot{position:absolute;top:50%;width:8px;height:8px;border-radius:50%;
  background:var(--fg);
  left:calc(4px + (100% - 8px)*var(--p));transform:translate(-50%,-50%)}
.scale.big-scale{height:22px;margin:14px 0 2px}
.scale.big-scale .tick{height:7px}
.scale.big-scale .dot{width:10px;height:10px}
.scale .med{position:absolute;top:50%;width:1px;height:13px;
  background:var(--muted-fg);
  left:calc(4px + (100% - 8px)*var(--p));transform:translate(-.5px,-50%)}
.scale .med-lab{position:absolute;top:-16px;white-space:nowrap;font-size:13px;
  color:var(--muted-fg);
  left:calc(4px + (100% - 8px)*var(--p));transform:translateX(-50%)}
.detail-axis{margin-top:1px}
.scale.big-scale.has-med{margin-top:36px}
footer{color:var(--muted-fg);font-size:14px;margin-top:36px;line-height:1.8}
.back{display:inline-block;color:var(--muted-fg);text-decoration:none;
  font-size:15.5px;padding:8px 10px 8px 0;margin-bottom:12px}
.hero{margin:28px 0 8px}
.hero-num{font-family:var(--font-mono);font-variant-numeric:tabular-nums;
  font-size:47px;line-height:1.1;font-weight:700;letter-spacing:-.015em}
.hero-num small{font-size:16px;font-weight:400;color:var(--muted-fg)}
.hero-num .pct{font-size:.55em;font-weight:700;color:inherit}
.hero-lab{color:var(--muted-fg);font-size:14.5px;margin-top:8px}
.hero-tag{font-weight:600;color:var(--fg);letter-spacing:.08em;margin-right:8px}
.dl{border-top:1px solid var(--border);border-bottom:1px solid var(--border);
  padding:2px 0;margin:24px 0;font-variant-numeric:tabular-nums}
.dl div{display:flex;justify-content:space-between;gap:16px;padding:10px 0;
  border-bottom:1px solid var(--border)}
.dl div:last-child{border-bottom:none}
.dl dt{color:var(--muted-fg);flex:none}
.dl dd{margin:0;text-align:right;font-weight:500;
  font-family:var(--font-mono);font-variant-numeric:tabular-nums}
.dl dd small{color:var(--muted-fg);font-weight:400;font-family:var(--font-sans)}
.pos{font-size:16px;line-height:1.8;margin:20px 0}
.chart{border-top:1px solid var(--border);padding:16px 0 4px;margin:24px 0}
.chart .t{font-size:15px;color:var(--muted-fg);margin:0 0 6px}
.chart svg{width:100%;height:auto;display:block}
.src{font-size:15px;margin:20px 0}
.src a{color:inherit;text-underline-offset:3px}
.fade{animation:fade var(--motion) var(--ease)}
@keyframes fade{from{opacity:0;transform:translateY(4px)}to{opacity:1;transform:none}}
:focus-visible{outline:2px solid var(--fg);outline-offset:2px}
@media(max-width:480px){
  body{font-size:15.5px}main{padding:24px 16px 36px}
  .row{padding:14px 0}.big{font-size:20.5px}
  .hero-num{font-size:43px}
}

/* 自适应：<720 移动单列（上）；720–1023 平板单列多字段；
   ≥1024 桌面同指数场内/场外并排两列，详情两栏。 */
@media(min-width:720px){
  main{max-width:920px;padding:40px 32px 52px}
  h1{font-size:26px}h2{font-size:20px}
  section{margin-top:48px}
  .col-lab{display:none}
  .colheads{display:grid;gap:10px;margin-top:10px;font-size:13px;
    font-weight:400;letter-spacing:.06em;color:var(--muted-fg)}
  .colheads span{text-align:right;white-space:nowrap}
  .colheads span:first-child,.colheads span:nth-child(2){text-align:left}
  .colheads .h-spark{text-align:center}
  .on-heads{grid-template-columns:minmax(120px,1fr) 62px 68px 80px 72px 64px 98px 14px}
  .off-heads{grid-template-columns:minmax(150px,1fr) 62px 80px 72px 64px 116px 14px}
  .row{display:grid;align-items:baseline;column-gap:10px;padding:14px 0}
  .rows-on .row{grid-template-columns:minmax(120px,1fr) 62px 68px 80px 72px 64px 98px 14px;
    grid-template-areas:"nm code price nav amt spark big chev" "scale scale scale scale scale scale scale scale"}
  .rows-off .row{grid-template-columns:minmax(150px,1fr) 62px 80px 72px 64px 116px 14px;
    grid-template-areas:"nm code nav fee spark big chev" "scale scale scale scale scale scale scale"}
  .spark{display:block;grid-area:spark;align-self:center}
  .r1{display:contents}
  .nm{grid-area:nm}
  .big{grid-area:big;justify-self:end}
  .chev{grid-area:chev;justify-self:end}
  .cell{display:block;color:var(--muted-fg);font-size:15px;white-space:nowrap;
    text-align:right}
  .c-code{grid-area:code;text-align:left}
  .c-price{grid-area:price}.c-nav{grid-area:nav}
  .c-amt{grid-area:amt}.c-fee{grid-area:fee}
  .r2{display:none}
  .scale{grid-area:scale}
  .hero{margin-top:36px}
  .chart{padding-top:20px}
}
@media(min-width:1024px){
  main{max-width:1240px;padding:48px 24px 60px}
  .channels{display:grid;grid-template-columns:1fr 1fr;gap:28px;
    align-items:start}
  .colheads,.row{column-gap:5px}
  .cell{font-size:14.5px}.big{font-size:18.5px}
  /* 桌面两列空间紧：场内成交额、场外申购费让位给微型走势（平板与详情仍有） */
  .c-amt,.h-amt,.c-fee,.h-fee{display:none}
  .spark svg{width:72px}
  .on-heads{grid-template-columns:minmax(72px,1fr) 58px 60px 72px 72px 92px 14px}
  .off-heads{grid-template-columns:minmax(96px,1fr) 58px 72px 72px 104px 14px}
  .rows-on .row{grid-template-columns:minmax(72px,1fr) 58px 60px 72px 72px 92px 14px;
    grid-template-areas:"nm code price nav spark big chev" "scale scale scale scale scale scale scale"}
  .rows-off .row{grid-template-columns:minmax(96px,1fr) 58px 72px 72px 104px 14px;
    grid-template-areas:"nm code nav spark big chev" "scale scale scale scale scale scale"}
  .row{transition:background var(--motion) var(--ease)}
  .row:hover{background:var(--hover)}
  .back:hover,.src a:hover{color:var(--fg)}
  .detail-grid{display:grid;grid-template-columns:400px minmax(0,1fr);
    gap:56px;align-items:start}
  .d-right .chart{border-top:none;margin-top:28px;padding-top:0}
  .hero-num{font-size:54px}
}
@media(min-width:1260px){
  main{padding-left:40px;padding-right:40px}
  .channels{gap:48px}
  .colheads,.row{column-gap:10px}
  .cell{font-size:15px}.big{font-size:21.5px}
  .c-fee{display:block}.h-fee{display:block}
  .spark svg{width:88px}
  .on-heads{grid-template-columns:minmax(96px,1fr) 60px 62px 76px 88px 98px 14px}
  .off-heads{grid-template-columns:minmax(80px,1fr) 60px 76px 64px 88px 112px 14px}
  .rows-on .row{grid-template-columns:minmax(96px,1fr) 60px 62px 76px 88px 98px 14px;
    grid-template-areas:"nm code price nav spark big chev" "scale scale scale scale scale scale scale"}
  .rows-off .row{grid-template-columns:minmax(80px,1fr) 60px 76px 64px 88px 112px 14px;
    grid-template-areas:"nm code nav fee spark big chev" "scale scale scale scale scale scale scale"}
}
@media(hover:hover) and (min-width:720px){
  .row:hover{background:var(--hover)}
}
@media(prefers-reduced-motion:reduce){
  *,*::before,*::after{animation-duration:0.01ms!important;
    transition-duration:0.01ms!important}
}
</style></head><body><main>
<div id="list">
<h1>QDII 通道比价</h1>
<div class="sub">市价为 __QD__ 收盘 · 净值为 __ND__ 公布 · 生成于 __GEN____VARIANT_LABEL__ · 点任意一行看详情</div>
__SECTIONS__
<footer>
溢价率 = 市价 ÷ 最新公布净值 − 1，场内按溢价率从低到高排。QDII 净值公布滞后一至两日，
溢价里包含净值日之后指数与汇率的变动，不是盘中估值，也不能直接当作申赎套利空间。<br>
场外按单日上限从高到低排，暂停申购的排最后。单日上限与申购费是天天基金渠道口径，
基金公司直销及其他代销渠道的限额可能不同；申购费为该渠道优惠后费率。<br>
场外只列人民币 A 类份额；LOF 场内外均可交易，两张表都列。暂停申购的单日上限不显示。<br>
__SCALE_NOTE__<br>
列表「走势」微型图（720px 以上宽度显示）：场内及 LOF 为近 60 个交易日事后溢价，
场外为近 30 个净值日净值；每只按自身区间归一化，只看形态，不比绝对值。<br>
来源：新浪行情（市价/成交额）、东方财富（公布净值）、天天基金（交易状态/限额/费率）。
本页只陈列公开数据，不构成投资建议，交易前以基金公司公告为准。
</footer>
</div>
<div id="detail" hidden></div>
</main>
<script id="d" type="application/json">__DATA__</script>
<script>
var DATA=JSON.parse(document.getElementById('d').textContent);
var ROWS=DATA.rows;
var VARIANT='__VARIANT__';
__HEAT_JS__
function esc(s){return String(s==null?'—':s).replace(/[&<>"]/g,function(c){
  return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function f(v,nd){return v==null?'—':Number(v).toFixed(nd==null?2:nd)}
function sf(v){return v==null?'—':(v<0?'−':'')+f(Math.abs(v))}
function paused(r){return (r.trade_status||'').indexOf('暂停')===0}
function limStr(r){var lim=r.daily_limit_yuan;
  if(lim==null||lim===0||paused(r))return '—';
  return lim>=1?lim.toLocaleString('zh-CN')+' 元':lim+' 元'}
function median(v){var s=v.slice().sort(function(a,b){return a-b});
  var m=Math.floor(s.length/2);
  return s.length%2?s[m]:(s[m-1]+s[m])/2}
function premPos(p){return Math.min(Math.max(p,0),25)/25}
function limPos(l){return Math.sqrt(Math.min(Math.max(l,0),1000)/1000)}
function scaleHtml(kind,value,med){
  var ticks=kind==='prem'?[0,5,10,15,20,25]:[0,10,100,1000];
  var pos=kind==='prem'?premPos:limPos;
  var h='<span class="scale big-scale'+(med!=null?' has-med':'')+'">';
  ticks.forEach(function(t){
    h+='<i class="tick" style="--p:'+pos(t).toFixed(4)+'"></i>'});
  if(med!=null){
    var mp=premPos(med);
    var tx=mp<0.12?'translateX(0)':mp>0.88?'translateX(-100%)':'translateX(-50%)';
    h+='<i class="med" style="--p:'+mp.toFixed(4)+'"></i>'+
       '<span class="med-lab num" style="--p:'+mp.toFixed(4)+
       ';transform:'+tx+'">同指数中位 '+sf(med)+'%</span>';
  }
  if(value!=null)
    h+='<i class="dot" style="--p:'+pos(value).toFixed(4)+'"></i>';
  h+='</span><span class="axis detail-axis num">';
  ticks.forEach(function(t,i){
    var lab=kind==='prem'?(t===25?'25%':String(t)):(t===1000?'1000元':String(t));
    var cls=i===0?'ax first':i===ticks.length-1?'ax last':'ax';
    h+='<span class="'+cls+'" style="--p:'+pos(t).toFixed(4)+'">'+lab+'</span>'});
  return h+'</span>';
}
function chart(hist){
  var v=hist.values,d=hist.dates,n=v.length;
  var lo=Math.min.apply(null,v),hi=Math.max.apply(null,v);
  var mn=lo,mx=hi;
  if(mx===mn){mx+=1;mn-=1}
  var pad=(mx-mn)*0.14;mx+=pad;mn-=pad;
  var W=640,H=224,L=8,R=8,T=24,B=32;
  var X=function(i){return L+(W-L-R)*(n===1?0.5:i/(n-1))};
  var Y=function(x){return T+(H-T-B)*(1-(x-mn)/(mx-mn))};
  var pts=v.map(function(x,i){return X(i).toFixed(1)+','+Y(x).toFixed(1)}).join(' ');
  var isP=hist.kind==='premium';
  var unit=isP?'%':'';
  var title=isP?'近 '+n+' 个交易日溢价率（事后口径）':'近 '+n+' 个净值日净值走势';
  var med=isP?median(v):null;
  var medSvg=med==null?'':'<line x1="'+L+'" x2="'+(W-R)+'" y1="'+Y(med).toFixed(1)+
    '" y2="'+Y(med).toFixed(1)+'" stroke="currentColor" stroke-width="1" '+
    'stroke-dasharray="4 4" opacity="0.35"/>'+
    '<text x="'+(W-R)+'" y="'+(Y(med)-7).toFixed(1)+'" font-size="13.5" '+
    'fill="currentColor" opacity="0.55" text-anchor="end">中位 '+(isP?sf(med):f(med))+unit+'</text>';
  var flo=isP?sf(lo):f(lo),fhi=isP?sf(hi):f(hi);
  return '<div class="chart"><p class="t">'+title+' · 区间 '+flo+unit+
    ' – '+fhi+unit+'</p>'+
    '<svg viewBox="0 0 '+W+' '+H+'" role="img" aria-label="'+title+'">'+
    medSvg+
    '<polyline points="'+pts+'" fill="none" stroke="currentColor" stroke-width="1.5" '+
    'stroke-linejoin="round" stroke-linecap="round"/>'+
    '<circle cx="'+X(n-1).toFixed(1)+'" cy="'+Y(v[n-1]).toFixed(1)+'" r="3" fill="currentColor"/>'+
    '<text x="'+(W-R)+'" y="'+Math.max(15,Y(v[n-1])-10).toFixed(1)+'" font-size="14.5" '+
    'font-weight="600" fill="currentColor" text-anchor="end">'+(isP?sf(v[n-1]):f(v[n-1]))+unit+'</text>'+
    '<text x="'+L+'" y="15" font-size="13.5" fill="currentColor" opacity="0.55">'+fhi+unit+'</text>'+
    '<text x="'+L+'" y="'+(H-B+3)+'" font-size="13.5" fill="currentColor" opacity="0.55">'+flo+unit+'</text>'+
    '<text x="'+L+'" y="'+(H-7)+'" font-size="13.5" fill="currentColor" opacity="0.55">'+d[0]+'</text>'+
    '<text x="'+(W-R)+'" y="'+(H-7)+'" font-size="13.5" fill="currentColor" opacity="0.55" text-anchor="end">'+d[n-1]+'</text>'+
    '</svg></div>';
}
function rankSentences(r){
  var out=[];
  if(r.channel!=='场外'&&r.premium_pct!=null){
    var peers=ROWS.filter(function(x){return x.index===r.index&&x.channel!=='场外'&&x.premium_pct!=null});
    var k=peers.filter(function(x){return x.premium_pct<r.premium_pct}).length+1;
    out.push('同指数场内共 '+peers.length+' 只，本只溢价率第 '+k+' 低。');
  }
  if(r.channel!=='场内'){
    if(paused(r)){
      out.push('场外当前暂停申购（天天基金渠道）。');
    }else if(r.daily_limit_yuan){
      var peers2=ROWS.filter(function(x){return x.index===r.index&&x.channel!=='场内'&&
        !paused(x)&&x.daily_limit_yuan});
      var k2=peers2.filter(function(x){return x.daily_limit_yuan>r.daily_limit_yuan}).length+1;
      out.push('同指数场外未暂停申购的共 '+peers2.length+
        ' 只（天天基金渠道），本只单日上限第 '+k2+' 高。');
    }
  }
  return out.join('');
}
function detail(r){
  var ch=r.channel==='both'?'LOF · 场内与场外均可交易':
         r.channel==='场内'?'场内 ETF':'场外 QDII（A类）';
  var h='<a class="back" href="#/">← 返回列表</a>';
  h+='<h1>'+esc(r.name)+'</h1>';
  h+='<div class="sub num">'+r.code+' · 跟踪'+esc(r.index)+' · '+ch+
     (r.scale_yi!=null?' · 规模 '+f(r.scale_yi)+' 亿元（'+esc(r.scale_date)+'）':'')+'</div>';
  var left='',right='';
  if(r.channel!=='场外'&&r.premium_pct!=null){
    var peers=ROWS.filter(function(x){return x.index===r.index&&
      x.channel!=='场外'&&x.premium_pct!=null});
    var med=peers.length?median(peers.map(function(x){return x.premium_pct})):null;
    var heroNum=sf(r.premium_pct)+'<small class="pct">%</small>';
    if(VARIANT==='heatmap')
      heroNum='<span class="chip hero-chip hp'+heatPremBand(r.premium_pct)+'">'+heroNum+'</span>';
    left+='<div class="hero"><div class="hero-num">'+heroNum+'</div>'+
       '<div class="hero-lab"><span class="hero-tag">溢价率</span>市价 '+f(r.price,3)+' ÷ 净值 '+f(r.nav,4)+
       '（'+esc(r.nav_date)+' 净值）− 1</div>'+
       (VARIANT==='heatmap'?'':scaleHtml('prem',r.premium_pct,med))+'</div>';
  }else if(r.channel!=='场内'){
    var big=paused(r)?'暂停申购':
      (r.daily_limit_yuan?limStr(r).replace(' 元','')+'<small> 元/日</small>':'—');
    var dotVal=(paused(r)||!r.daily_limit_yuan)?null:r.daily_limit_yuan;
    if(VARIANT==='heatmap'&&dotVal!=null)
      big='<span class="chip hero-chip hl'+heatLimBand(dotVal)+'">'+big+'</span>';
    left+='<div class="hero"><div class="hero-num">'+big+'</div>'+
       '<div class="hero-lab"><span class="hero-tag">单日上限</span>天天基金渠道</div>'+
       (VARIANT==='heatmap'?'':scaleHtml('lim',dotVal,null))+'</div>';
  }
  var items=[];
  if(r.channel!=='场外'){
    if(r.price!=null){
      items.push(['市价',f(r.price,3)+' 元 <small>'+esc(r.quote_date)+' '+esc(r.quote_time)+'</small>']);
      items.push(['最新公布净值',f(r.nav,4)+' 元 <small>'+esc(r.nav_date)+' 净值</small>']);
      items.push(['成交额',f(r.amount_yi)+' 亿元']);
    }else{
      items.push(['场内市价','— <small>新浪行情无报价</small>']);
      items.push(['最新公布净值',f(r.nav,4)+' 元 <small>'+esc(r.nav_date)+' 净值</small>']);
    }
  }
  if(r.channel!=='场内'){
    var status=r.trade_status||r.sgzt||'—';
    items.push(['申购状态',esc(status)+' <small>天天基金渠道</small>']);
    items.push(['单日上限',limStr(r)+(paused(r)?' <small>暂停申购，不显示</small>':
      ' <small>天天基金渠道</small>')]);
    items.push(['申购费',(r.fee_disc_pct==null?'—':f(r.fee_disc_pct)+'%')+
      (r.fee_orig_pct!=null?' <small>原价 '+f(r.fee_orig_pct)+'%</small>':'')]);
    if(r.channel==='场外')
      items.push(['最新公布净值',f(r.nav,4)+' 元 <small>'+esc(r.nav_date)+' 净值</small>']);
  }
  left+='<dl class="dl">'+items.map(function(it){
    return '<div><dt>'+it[0]+'</dt><dd>'+it[1]+'</dd></div>'}).join('')+'</dl>';
  var pos=rankSentences(r);
  if(pos)left+='<p class="pos">'+pos+'</p>';
  if(r.hist&&r.hist.values.length>1){
    right+=chart(r.hist);
    if(r.hist.kind==='premium'&&r.premium_pct!=null){
      var v=r.hist.values;
      var below=v.filter(function(x){return x<=r.premium_pct}).length;
      var pct=Math.round(below/v.length*100);
      right+='<p class="pos">当前溢价率 '+sf(r.premium_pct)+'%，高于近 '+v.length+
         ' 个交易日事后溢价中的约 '+pct+'%。事后溢价 = 当日收盘价 ÷ 当日净值 − 1，'+
         '净值是事后公布的，不是当时盘中能看到的溢价；当前溢价用最新市价对最新公布净值，'+
         '两者时点口径不同，分位只作位置参考。</p>';
    }
  }else{
    right+='<p class="pos">历史序列暂缺。</p>';
  }
  right+='<p class="src">来源：<a href="https://fund.eastmoney.com/'+r.code+
     '.html" target="_blank" rel="noopener">天天基金该基金页</a>'+
     ' · 市价与历史收盘价来自新浪行情，净值来自东方财富公布净值。</p>';
  h+='<div class="detail-grid"><div class="d-left">'+left+'</div>'+
     '<div class="d-right">'+right+'</div></div>';
  h+='<footer>__DETAIL_SCALE_NOTE__'+
     '单日上限与申购费是天天基金渠道口径，基金公司直销及其他代销渠道可能不同。'+
     '本页只陈列公开数据，不构成投资建议，交易前以基金公司公告为准。生成于 '+DATA.generated_at+'。</footer>';
  return h;
}
function route(){
  var m=location.hash.match(/^#\/(\d{6})$/);
  var list=document.getElementById('list'),det=document.getElementById('detail');
  if(m){
    var r=ROWS.find(function(x){return x.code===m[1]});
    det.innerHTML=r?detail(r):
      '<a class="back" href="#/">← 返回列表</a><h1>没有这只基金</h1>'+
      '<p class="pos">代码 '+esc(m[1])+' 不在本页标的池里。</p>';
    list.hidden=true;det.hidden=false;window.scrollTo(0,0);
    det.classList.remove('fade');void det.offsetWidth;det.classList.add('fade');
    document.title=r?r.name+' · QDII 通道比价':'QDII 通道比价';
  }else{
    det.hidden=true;list.hidden=false;document.title='QDII 通道比价';
  }
}
window.addEventListener('hashchange',route);
route();
</script>
</body></html>
"""
    # 热力档位色：实色底、深浅两模式共用，文字色逐档固定，
    # 对比度逐档验过（最低一档 4.74:1，其余更高）。
    heat_css = """
.summary{color:var(--muted-fg);font-size:14.5px;line-height:1.7;margin:8px 0 2px}
.summary b{color:var(--fg);font-weight:600}
.chip{display:inline-block;padding:4px 10px;border-radius:6px;line-height:1.25}
.chip small{color:inherit}
.hero-chip{padding:5px 16px;border-radius:10px}
.hp1{background:#fdecea;color:#7a271a}
.hp2{background:#fbd3cc;color:#7a271a}
.hp3{background:#f2a49b;color:#5f150e}
.hp4{background:#c93a32;color:#fff}
.hp5{background:#8f1d14;color:#fff}
.hl1{background:#f0f0f0;color:#000}
.hl2{background:#d9d9d9;color:#000}
.hl3{background:#b3b3b3;color:#000}
.hl4{background:#737373;color:#fff}
.hl5{background:#262626;color:#fff}
""" if heat else ""
    scale_note = (
        "数字底色分五档：场内溢价在 0–25% 量程内分档，红越深溢价越高"
        "（超过 25% 按最深一档，数字仍显示实际溢价率）；"
        "场外单日上限按平方根缩放在 0–1000 元量程内分档，灰越深上限越高"
        "（超过 1000 元按最深一档），暂停申购无底色、整行压灰。"
        if heat else
        "刻度点位置：场内为溢价率在 0–25% 线性量程中的位置"
        "（超过 25% 的点停在右端，数字仍显示实际溢价率）；"
        "场外为单日上限按平方根缩放在 0–1000 元量程中的位置"
        "（超过 1000 元停在右端），暂停申购不画点。")
    detail_note = (
        "头条数字底色分五档：溢价在 0–25% 量程内分档、红越深溢价越高，"
        "单日上限按平方根缩放在 0–1000 元量程内分档、灰越深上限越高，"
        "暂停申购无底色。"
        if heat else
        "刻度点位置：溢价为 0–25% 线性量程（超过 25% 停在右端），"
        "单日上限为平方根缩放到 0–1000 元（超过 1000 元停在右端），"
        "暂停申购不画点。")
    return (html.replace("__QD__", qd).replace("__ND__", nd)
            .replace("__GEN__", data["generated_at"])
            .replace("__VARIANT_LABEL__", "" if heat else " · 点阵版（历史变体）")
            .replace("__HEAT_CSS__", heat_css)
            .replace("__SCALE_NOTE__", scale_note)
            .replace("__DETAIL_SCALE_NOTE__", detail_note)
            .replace("__HEAT_JS__",
                     "function heatPremBand(p){var t=Math.min(Math.max(p,0),25)/25;\n"
                     "  return 1+(t>0.2)+(t>0.4)+(t>0.6)+(t>0.8)}\n"
                     "function heatLimBand(l){var t=limPos(l);\n"
                     "  return 1+(t>0.1)+(t>0.3162)+(t>0.5477)+(t>0.7746)}"
                     if heat else "")
            .replace("__VARIANT__", variant)
            .replace("__SECTIONS__", sections)
            .replace("__DATA__", embedded))


if __name__ == "__main__":
    main()
