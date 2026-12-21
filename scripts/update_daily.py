#!/usr/bin/env python3
"""
全球宏观金融每日监控台 · 每日自动采集脚本
整合 FRED API + yfinance + SPDR GLD 官方 CSV + CNN Fear & Greed + AkShare (可选)
运行后写入 data/latest_snapshot.json，供静态网页自动加载。
"""
from concurrent.futures import ThreadPoolExecutor
import datetime
import io
import json
import os
import pathlib
import re
import tomllib
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile
import requests
import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_PATH = ROOT / "data" / "latest_snapshot.json"


def _load_fred_key() -> str:
    k = os.getenv("FRED_API_KEY", "").strip()
    if k:
        return k
    for env_path in (ROOT / ".env", ROOT.parent / ".env"):
        if env_path.is_file():
            for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
                s = line.strip()
                if s.startswith("FRED_API_KEY="):
                    val = s.split("=", 1)[1].strip().strip('"').strip("'")
                    if val:
                        return val
    return ""


FRED_KEY = _load_fred_key()


def fetch_fred(series_id: str, limit: int = 10):
    if not FRED_KEY:
        return []
    url = (
        f"https://api.stlouisfed.org/fred/series/observations"
        f"?series_id={series_id}&api_key={FRED_KEY}&file_type=json"
        f"&sort_order=desc&limit={limit}"
    )
    r = requests.get(url, timeout=20)
    r.raise_for_status()
    obs = [o for o in r.json().get("observations", []) if o.get("value") not in (None, ".")]
    return [{"date": o["date"], "val": float(o["value"])} for o in obs]


def _load_alpaca_headers():
    for sp in (ROOT / ".streamlit" / "secrets.toml", ROOT.parent / ".streamlit" / "secrets.toml"):
        if sp.is_file():
            try:
                sec = tomllib.loads(sp.read_text(encoding="utf-8"))
                k = str(sec.get("ALPACA_API_KEY") or "").strip()
                s = str(sec.get("ALPACA_SECRET_KEY") or "").strip()
                if k and s:
                    return {"APCA-API-KEY-ID": k, "APCA-API-SECRET-KEY": s}
            except Exception:
                pass
    k = os.getenv("ALPACA_API_KEY", "").strip()
    s = os.getenv("ALPACA_SECRET_KEY", "").strip()
    return {"APCA-API-KEY-ID": k, "APCA-API-SECRET-KEY": s} if (k and s) else {}


def _fetch_alpaca_stocks(symbols, headers):
    out = {}
    if not headers:
        return out
    start = (datetime.date.today() - datetime.timedelta(days=370)).isoformat()
    end_ts = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ")
    page_token = None
    rows = {s: [] for s in symbols}
    while True:
        params = {
            "symbols": ",".join(symbols),
            "timeframe": "1Day",
            "start": f"{start}T00:00:00Z",
            "end": end_ts,
            "adjustment": "all",
            "feed": "sip",
            "limit": "10000",
        }
        if page_token:
            params["page_token"] = page_token
        r = requests.get("https://data.alpaca.markets/v2/stocks/bars", headers=headers, params=params, timeout=20)
        r.raise_for_status()
        data = r.json()
        for sym, bars in (data.get("bars") or {}).items():
            for b in bars:
                rows.setdefault(sym, []).append((pd.Timestamp(b["t"][:10]), float(b["h"]), float(b["l"]), float(b["c"])))
        page_token = data.get("next_page_token")
        if not page_token:
            break
    for sym, pts in rows.items():
        if pts:
            df = pd.DataFrame(pts, columns=["Date", "High", "Low", "Close"]).drop_duplicates("Date").set_index("Date").sort_index()
            out[sym] = df
    return out


def _fetch_alpaca_btc(headers):
    if not headers:
        return None
    start = (datetime.date.today() - datetime.timedelta(days=370)).isoformat()
    r = requests.get(
        "https://data.alpaca.markets/v1beta3/crypto/us/bars",
        headers=headers,
        params={"symbols": "BTC/USD", "timeframe": "1Day", "start": f"{start}T00:00:00Z", "limit": "1000"},
        timeout=15,
    )
    if r.status_code != 200:
        return None
    bars = (r.json().get("bars") or {}).get("BTC/USD") or []
    if not bars:
        return None
    pts = [(pd.Timestamp(b["t"][:10]), float(b["h"]), float(b["l"]), float(b["c"])) for b in bars]
    return pd.DataFrame(pts, columns=["Date", "High", "Low", "Close"]).drop_duplicates("Date").set_index("Date").sort_index()


def _fetch_coinbase_btc():
    r = requests.get(
        "https://api.exchange.coinbase.com/products/BTC-USD/candles",
        params={"granularity": 86400},
        headers={"User-Agent": "Mozilla/5.0"},
        timeout=15,
    )
    if r.status_code != 200:
        return None
    raw = r.json()
    if not isinstance(raw, list) or not raw:
        return None
    pts = [
        (pd.Timestamp(int(c[0]), unit="s").normalize(), float(c[2]), float(c[1]), float(c[4]))
        for c in raw if len(c) >= 5
    ]
    return pd.DataFrame(pts, columns=["Date", "High", "Low", "Close"]).drop_duplicates("Date").set_index("Date").sort_index()


def _fetch_cboe_vol_indices():
    out = {}
    cdn_urls = {
        "VIX": "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv",
        "VIX3M": "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX3M_History.csv",
        "VIX9D": "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX9D_History.csv",
        "VIX1D": "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX1D_History.csv",
    }
    for col, url in cdn_urls.items():
        try:
            r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
            if r.status_code != 200:
                continue
            df = pd.read_csv(io.StringIO(r.text))
            dcol = next((c for c in df.columns if "DATE" in str(c).upper()), df.columns[0])
            ccol = next((c for c in df.columns if "CLOSE" in str(c).upper()), df.columns[-1])
            hcol = next((c for c in df.columns if "HIGH" in str(c).upper()), ccol)
            lcol = next((c for c in df.columns if "LOW" in str(c).upper()), ccol)
            df["_dt"] = pd.to_datetime(df[dcol], errors="coerce")
            df = df.dropna(subset=["_dt"]).drop_duplicates("_dt", keep="last").set_index("_dt").sort_index().tail(260)
            c = pd.to_numeric(df[ccol], errors="coerce")
            h = pd.to_numeric(df[hcol], errors="coerce").fillna(c)
            l = pd.to_numeric(df[lcol], errors="coerce").fillna(c)
            sub = pd.DataFrame({"High": h, "Low": l, "Close": c}).dropna(subset=["Close"])
            if not sub.empty:
                out[col] = sub
        except Exception:
            pass
    if len(out) < 4:
        pq = ROOT.parent / "data" / "macro" / "cboe_vix_term_daily.parquet"
        if pq.is_file():
            df = pd.read_parquet(pq)
            df["date"] = pd.to_datetime(df["date"])
            df = df.drop_duplicates("date", keep="last").set_index("date").sort_index().tail(260)
            for col in ("VIX", "VIX3M", "VIX9D", "VIX1D"):
                if col not in out and col in df.columns:
                    s = pd.to_numeric(df[col], errors="coerce").dropna()
                    if not s.empty:
                        out[col] = pd.DataFrame({"High": s, "Low": s, "Close": s}, index=s.index)
    return out


def _fetch_ecb_fx_90d():
    out = {}
    try:
        r = requests.get("https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist-90d.xml", headers={"User-Agent": "Mozilla/5.0"}, timeout=15)
        if r.status_code != 200:
            return out
        root = ET.fromstring(r.content)
        ns = {"e": "http://www.ecb.int/vocabulary/2002-08-01/eurofxref"}
        rows = {k: [] for k in ("DXY", "USDJPY", "AUDUSD", "CADJPY")}
        for day in root.findall(".//e:Cube[@time]", ns):
            dt = pd.Timestamp(day.attrib["time"])
            rates = {c.attrib["currency"]: float(c.attrib["rate"]) for c in day.findall("e:Cube", ns)}
            usd = rates.get("USD")
            if not usd:
                continue
            jpy = rates.get("JPY")
            aud = rates.get("AUD")
            cad = rates.get("CAD")
            gbp = rates.get("GBP")
            sek = rates.get("SEK")
            chf = rates.get("CHF")
            if jpy:
                rows["USDJPY"].append((dt, jpy / usd))
            if aud:
                rows["AUDUSD"].append((dt, usd / aud))
            if jpy and cad:
                rows["CADJPY"].append((dt, jpy / cad))
            if all((jpy, cad, gbp, sek, chf)):
                eurusd = usd
                usdjpy = jpy / usd
                gbpusd = usd / gbp
                usdcad = cad / usd
                usdsek = sek / usd
                usdchf = chf / usd
                dxy = 50.14348112 * (eurusd ** -0.576) * (usdjpy ** 0.136) * (gbpusd ** -0.119) * (usdcad ** 0.091) * (usdsek ** 0.042) * (usdchf ** 0.036)
                rows["DXY"].append((dt, dxy))
        for k, pts in rows.items():
            if pts:
                s = pd.Series({d: v for d, v in pts}).sort_index()
                out[k] = pd.DataFrame({"High": s, "Low": s, "Close": s}, index=s.index)
    except Exception:
        pass
    return out


def _fetch_cnbc_quotes(symbols):
    out = {}
    if not symbols:
        return out
    try:
        url = (
            "https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol"
            f"?symbols={'|'.join(symbols)}&requestMethod=itv&noform=1&partnerId=2&fund=1&exthrs=1&output=json"
        )
        r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=12)
        if r.status_code != 200:
            return out
        items = r.json().get("FormattedQuoteResult", {}).get("FormattedQuote", [])
        if isinstance(items, dict):
            items = [items]
        for q in items:
            sym = q.get("symbol")
            last_s = str(q.get("last") or "").replace(",", "").strip()
            if not sym or not last_s:
                continue
            try:
                last_v = float(last_s)
            except Exception:
                continue
            prev_s = str(q.get("previous_day_closing") or "").replace(",", "").strip()
            try:
                prev_v = float(prev_s) if prev_s else last_v
            except Exception:
                prev_v = last_v
            lt = str(q.get("last_time") or "")
            dt_str = lt[:10] if len(lt) >= 10 and lt[4] == "-" else datetime.date.today().isoformat()
            out[sym] = {"last": last_v, "prev": prev_v, "asOf": dt_str}
    except Exception:
        pass
    return out


def _fetch_swissquote_bbo(base: str, quote: str):
    try:
        r = requests.get(
            f"https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/{base}/{quote}",
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        if r.status_code != 200:
            return None
        d = r.json()[0]
        p = d["spreadProfilePrices"][0]
        mid = (float(p["bid"]) + float(p["ask"])) / 2.0
        ts = d.get("ts")
        dt_str = pd.Timestamp(int(ts), unit="ms", tz="UTC").strftime("%Y-%m-%d") if ts else datetime.date.today().isoformat()
        return {"last": mid, "asOf": dt_str}
    except Exception:
        return None


def _overlay_live_quote(df, live_q):
    if not live_q or live_q.get("last") is None:
        return df
    dt = pd.Timestamp(live_q["asOf"])
    last_v = float(live_q["last"])
    prev_v = float(live_q.get("prev") or last_v)
    if df is not None and not df.empty:
        df = df.copy()
        if dt in df.index:
            df.loc[dt, ["High", "Low", "Close"]] = [
                max(float(df.loc[dt, "High"]), last_v),
                min(float(df.loc[dt, "Low"]), last_v),
                last_v,
            ]
        else:
            df.loc[dt] = {"High": last_v, "Low": last_v, "Close": last_v}
            df = df.sort_index()
        return df
    prev_dt = dt - pd.Timedelta(days=1)
    return pd.DataFrame(
        {"High": [prev_v, last_v], "Low": [prev_v, last_v], "Close": [prev_v, last_v]},
        index=pd.DatetimeIndex([prev_dt, dt]),
    )


def _fetch_fred_fx():
    out = {}
    for k, sid in (("DXY", "DTWEXBGS"), ("USDJPY", "DEXJPUS"), ("AUDUSD", "DEXUSAL"), ("USDCAD", "DEXCAUS")):
        try:
            obs = fetch_fred(sid, limit=260)
            if obs:
                s = pd.Series({pd.Timestamp(o["date"]): o["val"] for o in obs}).sort_index()
                out[k] = pd.DataFrame({"High": s, "Low": s, "Close": s}, index=s.index)
        except Exception:
            pass
    if "USDJPY" in out and "USDCAD" in out:
        jpy = out["USDJPY"]["Close"]
        cad = out["USDCAD"]["Close"]
        common = jpy.index.intersection(cad.index)
        if not common.empty:
            cj = (jpy.loc[common] / cad.loc[common]).dropna()
            out["CADJPY"] = pd.DataFrame({"High": cj, "Low": cj, "Close": cj}, index=cj.index)
    out.pop("USDCAD", None)
    return out


def _fetch_yahoo_chart_single(yf_sym):
    try:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(yf_sym)}?range=1y&interval=1d"
        r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
        if r.status_code != 200:
            return None
        res = r.json()["chart"]["result"][0]
        ts = res.get("timestamp") or []
        q = (res.get("indicators") or {}).get("quote", [{}])[0]
        rows = []
        for t, h, l, c in zip(ts, q.get("high") or [], q.get("low") or [], q.get("close") or []):
            if c is None:
                continue
            dt = pd.Timestamp(t, unit="s", tz="UTC").tz_convert("America/New_York").normalize().tz_localize(None)
            rows.append((dt, float(h if h is not None else c), float(l if l is not None else c), float(c)))
        if not rows:
            return None
        return pd.DataFrame(rows, columns=["Date", "High", "Low", "Close"]).drop_duplicates("Date").set_index("Date").sort_index()
    except Exception:
        return None


def fetch_gld_tonnes():
    url = "https://api.spdrgoldshares.com/api/v1/historical-archive?product=gld&exchange=NYSE&lang=en"
    r = requests.get(url, timeout=25, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    z = zipfile.ZipFile(io.BytesIO(r.content))
    ns = {"a": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    ss = []
    if "xl/sharedStrings.xml" in z.namelist():
        ss = [
            "".join(t.text or "" for t in si.findall(".//a:t", ns))
            for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("a:si", ns)
        ]
    sheet_name = "xl/worksheets/sheet2.xml" if "xl/worksheets/sheet2.xml" in z.namelist() else "xl/worksheets/sheet1.xml"
    rows = ET.fromstring(z.read(sheet_name)).findall(".//a:sheetData/a:row", ns)

    def _parse_row(row_el):
        vals = []
        for c in row_el.findall("a:c", ns):
            v = c.find("a:v", ns)
            if v is None or v.text is None:
                vals.append("")
            elif c.attrib.get("t") == "s":
                vals.append(ss[int(v.text)])
            else:
                vals.append(v.text)
        return vals

    parsed = [_parse_row(row_el) for row_el in rows]
    hdr_idx = next((i for i, row in enumerate(parsed) if any("Tonnes" in str(x) for x in row)), None)
    if hdr_idx is None:
        return None
    hdr = parsed[hdr_idx]
    date_col = next((i for i, h in enumerate(hdr) if "Date" in str(h)), 0)
    tonnes_col = next((i for i, h in enumerate(hdr) if "Tonnes" in str(h)), None)
    if tonnes_col is None:
        return None
    valid = []
    for row in parsed[hdr_idx + 1 :]:
        if len(row) > max(date_col, tonnes_col) and row[date_col] and row[tonnes_col]:
            try:
                t_val = float(row[tonnes_col])
                d_str = pd.to_datetime(row[date_col]).strftime("%Y-%m-%d")
                valid.append((d_str, t_val))
            except Exception:
                continue
    if not valid:
        return None
    latest_date, latest_val = valid[-1]
    prev_val = valid[-2][1] if len(valid) > 1 else latest_val
    return {
        "val": round(latest_val, 2),
        "prev": round(prev_val, 2),
        "asOf": latest_date,
        "source": "SPDR Gold Shares Official XLSX",
        "quality": "current",
    }


def fetch_cftc_gold_cot():
    url = (
        "https://publicreporting.cftc.gov/resource/72hh-3qpy.json"
        "?cftc_contract_market_code=088691&$order=report_date_as_yyyy_mm_dd%20DESC&$limit=2"
    )
    r = requests.get(url, timeout=20, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    rows = r.json()
    if not rows:
        return None
    cur = rows[0]
    prv = rows[1] if len(rows) > 1 else cur
    net_cur = int(float(cur["m_money_positions_long_all"])) - int(float(cur["m_money_positions_short_all"]))
    net_prv = int(float(prv["m_money_positions_long_all"])) - int(float(prv["m_money_positions_short_all"]))
    oi_cur = int(float(cur["open_interest_all"]))
    oi_prv = int(float(prv["open_interest_all"]))
    return {
        "netLong": net_cur,
        "wowChg": net_cur - net_prv,
        "oi": oi_cur,
        "oiWowChg": oi_cur - oi_prv,
        "asOf": str(cur["report_date_as_yyyy_mm_dd"])[:10],
        "source": "CFTC Disaggregated COT (COMEX Gold)",
        "quality": "current",
    }


def fetch_cnn_fear_greed():
    url = "https://production.dataviz.cnn.io/index/fearandgreed/graphdata"
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    r = requests.get(url, timeout=15, headers=headers)
    r.raise_for_status()
    fg = r.json().get("fear_and_greed") or {}
    if fg.get("score") is None:
        return None
    rating = str(fg.get("rating") or "").strip().title() or "Neutral"
    ts = str(fg.get("timestamp") or "")[:10] or datetime.date.today().isoformat()
    return {
        "val": round(float(fg["score"]), 2),
        "prev": round(float(fg["previous_close"]), 2) if fg.get("previous_close") is not None else None,
        "label": rating,
        "asOf": ts,
        "source": "CNN Fear & Greed JSON",
        "quality": "current",
    }


def fetch_jgb10_mof():
    url = "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv"
    r = requests.get(url, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    rows = []
    hdr_idx = None
    col_10y = None
    for i, raw_line in enumerate(r.text.splitlines()):
        parts = [p.strip().strip('"') for p in raw_line.split(",")]
        if hdr_idx is None:
            if "Date" in parts and "10Y" in parts:
                hdr_idx = i
                col_10y = parts.index("10Y")
            continue
        if len(parts) > col_10y and parts[0] and parts[col_10y]:
            try:
                dt = pd.to_datetime(parts[0]).strftime("%Y-%m-%d")
                val = round(float(parts[col_10y]), 3)
                rows.append((dt, val))
            except Exception:
                continue
    if not rows:
        return None, None
    latest_dt, latest_val = rows[-1]
    prev_val = rows[-2][1] if len(rows) > 1 else latest_val
    jgb_obj = {
        "val": round(latest_val, 2),
        "prev": round(prev_val, 2),
        "asOf": latest_dt,
        "source": "Japan MOF Official CSV",
        "quality": "current",
    }
    series_tail = rows[-12:]
    return jgb_obj, {
        "jgbDates": [d[5:] for d, _ in series_tail],
        "jgbVals": [round(v, 2) for _, v in series_tail],
    }


_BROWSER_HDR = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
}


def fetch_cfets_dr_rates(existing_pboc: dict | None = None):
    """Official CFETS JSON for China interbank DR001/DR007/DR014 weighted rates (zero lag)."""
    url = "https://www.chinamoney.com.cn/r/cms/www/chinamoney/data/currency/prr-md.json"
    r = requests.get(url, headers=_BROWSER_HDR, timeout=10)
    r.raise_for_status()
    payload = r.json()
    recs = payload.get("records") or []
    by_code = {str(x.get("productCode") or "").upper(): x for x in recs}
    if "DR007" not in by_code and "DR001" not in by_code:
        return None
    show_cn = str((payload.get("data") or {}).get("showDateCN") or "")
    as_of = show_cn[:10] if len(show_cn) >= 10 else datetime.date.today().isoformat()
    out = dict(existing_pboc or {})
    for code, key in (("DR001", "dr001"), ("DR007", "dr007"), ("DR014", "dr014")):
        rec = by_code.get(code)
        if rec:
            raw = rec.get("weightedRate") or rec.get("latestRate")
            try:
                out[key] = round(float(raw), 4)
            except (TypeError, ValueError):
                pass
    out["asOf"] = as_of
    out["source"] = "CFETS 官方 JSON (DR001/DR007)"
    out["quality"] = "current"
    return out


def fetch_aaii_sentiment():
    """Official AAII weekly Investor Sentiment Survey (3-tier free fallback: Web -> Table -> Substack RSS)."""
    import html as _html
    import xml.etree.ElementTree as _ET
    from email.utils import parsedate_to_datetime as _parsedate

    # Tier 1: AAII official survey page (.datebars cards with full MM/DD/YYYY dates)
    try:
        r = requests.get("https://www.aaii.com/sentimentsurvey", headers=_BROWSER_HDR, timeout=15)
        r.raise_for_status()
        pat = re.compile(
            r'<div[^>]*class="date"[^>]*>\s*(\d{1,2}/\d{1,2}/\d{4})\s*</div>.*?'
            r'class="bar\s+bullish"[^>]*>\s*([0-9.]+)%\s*</div>.*?'
            r'class="bar\s+neutral"[^>]*>\s*([0-9.]+)%\s*</div>.*?'
            r'class="bar\s+bearish"[^>]*>\s*([0-9.]+)%\s*</div>',
            re.S | re.I,
        )
        rows = []
        for m in pat.finditer(r.text):
            dt = datetime.datetime.strptime(m.group(1), "%m/%d/%Y").date()
            rows.append((dt, round(float(m.group(2)), 1), round(float(m.group(3)), 1), round(float(m.group(4)), 1)))
        if rows:
            rows.sort(key=lambda x: x[0])
            cur = rows[-1]
            prv = rows[-2] if len(rows) > 1 else cur
            return {
                "bull": cur[1],
                "neutral": cur[2],
                "bear": cur[3],
                "spread": round(cur[1] - cur[3], 1),
                "prevSpread": round(prv[1] - prv[3], 1),
                "asOf": cur[0].isoformat(),
                "source": "AAII Official Web",
                "quality": "current",
            }
    except Exception as e:
        print(f"[WARN] AAII Web tier1: {e}")

    # Tier 2: AAII official past results HTML table
    try:
        r = requests.get("https://www.aaii.com/sentimentsurvey/sent_results", headers=_BROWSER_HDR, timeout=15)
        r.raise_for_status()
        pat = re.compile(
            r'<tr[^>]*align="center"[^>]*>.*?'
            r'<td[^>]*>\s*([A-Za-z]{3,9}\s+\d{1,2})\s*</td>.*?'
            r'<td[^>]*>\s*([0-9.]+)%\s*</td>.*?'
            r'<td[^>]*>\s*([0-9.]+)%\s*</td>.*?'
            r'<td[^>]*>\s*([0-9.]+)%\s*</td>',
            re.S | re.I,
        )
        today = datetime.date.today()
        yr = today.year
        prev_month = None
        rows = []
        for m in pat.finditer(r.text):
            raw_d = re.sub(r"\s+", " ", m.group(1).strip())
            parsed = None
            for fmt in ("%b %d %Y", "%B %d %Y"):
                try:
                    parsed = datetime.datetime.strptime(f"{raw_d} {yr}", fmt).date()
                    break
                except ValueError:
                    continue
            if parsed is None:
                continue
            if prev_month is None and parsed > today + datetime.timedelta(days=7):
                yr -= 1
                parsed = parsed.replace(year=yr)
            elif prev_month is not None and parsed.month > prev_month + 6:
                yr -= 1
                parsed = parsed.replace(year=yr)
            prev_month = parsed.month
            rows.append((parsed, round(float(m.group(2)), 1), round(float(m.group(3)), 1), round(float(m.group(4)), 1)))
            if len(rows) >= 2:
                break
        if rows:
            cur = rows[0]
            prv = rows[1] if len(rows) > 1 else cur
            return {
                "bull": cur[1],
                "neutral": cur[2],
                "bear": cur[3],
                "spread": round(cur[1] - cur[3], 1),
                "prevSpread": round(prv[1] - prv[3], 1),
                "asOf": cur[0].isoformat(),
                "source": "AAII Official Table",
                "quality": "current",
            }
    except Exception as e:
        print(f"[WARN] AAII Table tier2: {e}")

    # Tier 3: AAII official Substack RSS (CDN-hosted, resilient to datacenter WAF)
    r = requests.get("https://insights.aaii.com/feed", headers=_BROWSER_HDR, timeout=15)
    r.raise_for_status()
    root = _ET.fromstring(r.content)
    parsed_items = []
    for item in root.findall(".//item"):
        title = item.findtext("title") or ""
        if "Sentiment Survey" not in title:
            continue
        raw_body = (
            item.findtext("{http://purl.org/rss/1.0/modules/content/}encoded")
            or item.findtext("description")
            or ""
        )
        txt = _html.unescape(re.sub(r"<[^>]+>", " ", raw_body))
        mb = re.search(r"Bullish:\s*([0-9.]+)%", txt, re.I)
        mn = re.search(r"Neutral:\s*([0-9.]+)%", txt, re.I)
        mr = re.search(r"Bearish:\s*([0-9.]+)%", txt, re.I)
        if not (mb and mn and mr):
            continue
        pub_s = item.findtext("pubDate") or ""
        try:
            pub_dt = _parsedate(pub_s).date()
            days_back = (pub_dt.weekday() - 2) % 7
            as_of = (pub_dt - datetime.timedelta(days=days_back)).isoformat()
        except Exception:
            as_of = datetime.date.today().isoformat()
        parsed_items.append((as_of, round(float(mb.group(1)), 1), round(float(mn.group(1)), 1), round(float(mr.group(1)), 1)))
        if len(parsed_items) >= 2:
            break
    if parsed_items:
        cur = parsed_items[0]
        prv = parsed_items[1] if len(parsed_items) > 1 else cur
        return {
            "bull": cur[1],
            "neutral": cur[2],
            "bear": cur[3],
            "spread": round(cur[1] - cur[3], 1),
            "prevSpread": round(prv[1] - prv[3], 1),
            "asOf": cur[0],
            "source": "AAII Official RSS",
            "quality": "current",
        }
    return None


def fetch_cboe_pcr(existing_pcr: dict | None = None):
    """Official Cboe Daily Market Statistics JSON (walks back up to 5 calendar days)."""
    today = datetime.date.today()
    for delta in range(0, 6):
        d = (today - datetime.timedelta(days=delta)).isoformat()
        url = f"https://cdn.cboe.com/data/us/options/market_statistics/daily/{d}_daily_options"
        try:
            r = requests.get(url, headers=_BROWSER_HDR, timeout=8)
            if r.status_code != 200:
                continue
            ratios = {str(x.get("name") or "").upper(): x.get("value") for x in (r.json().get("ratios") or [])}
            eq = ratios.get("EQUITY PUT/CALL RATIO")
            tot = ratios.get("TOTAL PUT/CALL RATIO")
            idx = ratios.get("INDEX PUT/CALL RATIO")
            if eq is None and tot is None:
                continue
            out = dict(existing_pcr or {})
            if eq is not None:
                out["equity"] = round(float(eq), 2)
            if tot is not None:
                out["total"] = round(float(tot), 2)
            if idx is not None:
                out["indexOpt"] = round(float(idx), 2)
            out["asOf"] = d
            out["source"] = "Cboe Official Daily JSON"
            out["quality"] = "current"
            return out
        except Exception:
            continue
    return None


def fetch_shiller_cape(spy_price: float | None = None, existing_cape: dict | None = None):
    """Dynamically resolve Shiller ie_data.xls from shillerdata.com (fallback Yale mirror)."""
    xls_url = "http://www.econ.yale.edu/~shiller/data/ie_data.xls"
    try:
        sh = requests.get("https://shillerdata.com/", headers=_BROWSER_HDR, timeout=10).text
        # shillerdata.com (GoDaddy) embeds CDN links like "//img1.wsimg.com/.../ie_data.xls" in JSON/script blocks
        links = re.findall(r'(?:https?:)?//[^"\'\s<>\\]+ie_data\.xlsx?', sh, re.I)
        if not links:
            links = re.findall(r'href=["\']([^"\']*ie_data\.xlsx?[^"\']*)["\']', sh, re.I)
        # Prefer non-Yale live links over the frozen 2023-09 Yale mirror
        live_links = [u for u in links if "econ.yale.edu" not in u.lower()]
        chosen = live_links[0] if live_links else (links[0] if links else None)
        if chosen:
            xls_url = (
                chosen if chosen.startswith("http")
                else ("https:" + chosen if chosen.startswith("//") else "https://shillerdata.com/" + chosen.lstrip("/"))
            )
    except Exception:
        pass
    r = requests.get(xls_url, headers=_BROWSER_HDR, timeout=15)
    r.raise_for_status()
    ie = pd.read_excel(io.BytesIO(r.content), sheet_name="Data", header=7)
    ie["Date_num"] = pd.to_numeric(ie["Date"], errors="coerce")
    ie["CAPE_num"] = pd.to_numeric(ie["CAPE"], errors="coerce")
    ie["P_num"] = pd.to_numeric(ie["P"], errors="coerce")
    v = ie.dropna(subset=["Date_num", "CAPE_num"])
    if v.empty:
        return None
    row = v.iloc[-1]
    d_str = f"{row['Date_num']:.2f}".replace(".", "-")
    cape_val = round(float(row["CAPE_num"]), 2)
    daily_est = cape_val
    if spy_price and pd.notna(row["P_num"]) and float(row["P_num"]) > 0:
        daily_est = round(cape_val * (spy_price * 10.0) / float(row["P_num"]), 2)
    quality = "current"
    try:
        yr, mo = (int(x) for x in d_str.split("-")[:2])
        age_months = (datetime.now(timezone.utc).year - yr) * 12 + (datetime.now(timezone.utc).month - mo)
        if age_months > 4:
            quality = "stale"
    except Exception:
        pass
    out = dict(existing_cape or {})
    out.update({
        "val": cape_val,
        "dailyEst": daily_est,
        "asOf": d_str,
        "source": "Shiller Official XLS (ie_data.xls)",
        "quality": quality,
    })
    return out


def fetch_buffett_indicator(existing_buffett: dict | None = None):
    """Live daily Buffett Indicator = Wilshire 5000 (^W5000, $B) / FRED GDP ($B) * 100."""
    gdp_obs = fetch_fred("GDP", limit=2)
    w5_df = _fetch_yahoo_chart_single("^W5000")
    if not gdp_obs or w5_df is None or w5_df.empty:
        return None
    gdp_t = float(gdp_obs[0]["val"]) / 1000.0
    mcap_t = float(w5_df["Close"].iloc[-1]) / 1000.0
    if gdp_t <= 0:
        return None
    out = dict(existing_buffett or {})
    out.update({
        "val": round(mcap_t / gdp_t * 100.0, 1),
        "marketCapT": round(mcap_t, 2),
        "gdpT": round(gdp_t, 2),
        "asOf": str(w5_df.index[-1].date()),
        "source": "Wilshire 5000 (^W5000) / FRED GDP",
        "quality": "current",
    })
    return out


def fetch_ai_credit_proxy(existing_cds: dict | None = None, headers: dict | None = None):
    """Daily public credit proxy for AI Compute 5Y CDS: FRED BBB/BB OAS + ORCL/CRWV live quotes."""
    out = dict(existing_cds or {})
    dates = []
    for sid, key in (("BAMLC0A4CBBB", "bbbOas"), ("BAMLH0A1HYBB", "bbOas")):
        try:
            obs = fetch_fred(sid, limit=2)
            if obs:
                out[key] = int(round(obs[0]["val"] * 100))
                dates.append(obs[0]["date"])
        except Exception:
            pass
    alpaca_ai = {}
    if headers:
        try:
            alpaca_ai = _fetch_alpaca_stocks(["ORCL", "CRWV"], headers)
        except Exception:
            alpaca_ai = {}
    for sym, px_k, chg_k in (("ORCL", "orclPx", "orclChgPct"), ("CRWV", "crwvPx", "crwvChgPct")):
        df = alpaca_ai.get(sym)
        if df is None or df.empty:
            df = _fetch_yahoo_chart_single(sym)
        if df is not None and not df.empty:
            last = float(df["Close"].iloc[-1])
            prev = float(df["Close"].iloc[-2]) if len(df) > 1 else last
            out[px_k] = round(last, 2)
            out[chg_k] = round((last / prev - 1.0) * 100.0, 2) if prev else 0.0
            dates.append(str(df.index[-1].date()))
    if not dates:
        return None
    out["asOf"] = max(dates)
    out["source"] = "FRED BBB/BB OAS + ORCL/CRWV (AI信用代理)"
    out["quality"] = "proxy_free"
    return out


def main():
    existing = json.loads(OUT_PATH.read_text(encoding="utf-8")) if OUT_PATH.exists() else {}
    snap = existing.get("snapshot", existing) if isinstance(existing, dict) else {}

    alpaca_stocks = [
        "VOO", "QQQ", "SOXX", "SPY", "IWM", "RSP", "AAPL", "HYG", "LQD", "IEF",
        "XLK", "XLP", "XLB", "XLRE", "XLU", "GDX", "GLD",
    ]
    snap.setdefault("tickers", {})
    hist_closes = {}
    frames = {}
    sources = {}

    headers = _load_alpaca_headers()
    try:
        for sym, df in _fetch_alpaca_stocks(alpaca_stocks, headers).items():
            frames[sym] = df
            sources[sym] = f"Alpaca SIP ({sym})"
    except Exception as e:
        print(f"[WARN] Alpaca stocks failed: {e}")

    try:
        btc_df = _fetch_alpaca_btc(headers)
        if btc_df is not None:
            frames["BTC"] = btc_df
            sources["BTC"] = "Alpaca Crypto (BTC/USD)"
    except Exception as e:
        print(f"[WARN] Alpaca BTC failed: {e}")
    if "BTC" not in frames:
        try:
            cb_btc = _fetch_coinbase_btc()
            if cb_btc is not None:
                frames["BTC"] = cb_btc
                sources["BTC"] = "Coinbase Public (BTC-USD)"
        except Exception as e:
            print(f"[WARN] Coinbase BTC failed: {e}")

    for k, df in _fetch_cboe_vol_indices().items():
        frames[k] = df
        sources[k] = f"CBOE Official CSV ({k})"

    # FX & Metals & MOVE: ECB 90d official history + CNBC live 24h quotes (+ Swissquote / FRED / Yahoo fallbacks)
    ecb_fx = _fetch_ecb_fx_90d()
    cnbc_map = {"MOVE": ".MOVE", "DXY": ".DXY", "USDJPY": "JPY=", "AUDUSD": "AUD=", "CADJPY": "CADJPY=", "XAU": "XAU="}
    missing_etfs = [s for s in alpaca_stocks if s not in frames]
    cnbc_q = _fetch_cnbc_quotes(list(cnbc_map.values()) + missing_etfs)
    for sym in missing_etfs:
        if sym in cnbc_q:
            frames[sym] = _overlay_live_quote(None, cnbc_q[sym])
            sources[sym] = f"CNBC Quote ({sym})"

    for k in ("DXY", "USDJPY", "AUDUSD", "CADJPY"):
        base_df = ecb_fx.get(k)
        q = cnbc_q.get(cnbc_map[k])
        if q:
            frames[k] = _overlay_live_quote(base_df, q)
            sources[k] = f"CNBC + ECB FX ({cnbc_map[k]})" if base_df is not None else f"CNBC FX ({cnbc_map[k]})"
        elif base_df is not None:
            sq_pairs = {"USDJPY": ("USD", "JPY"), "AUDUSD": ("AUD", "USD"), "CADJPY": ("CAD", "JPY")}
            sq = _fetch_swissquote_bbo(*sq_pairs[k]) if k in sq_pairs else None
            frames[k] = _overlay_live_quote(base_df, sq) if sq else base_df
            sources[k] = f"Swissquote + ECB ({k})" if sq else f"ECB Official XML ({k})"
    if not all(k in frames for k in ("DXY", "USDJPY", "AUDUSD", "CADJPY")):
        for k, df in _fetch_fred_fx().items():
            if k not in frames:
                frames[k] = df
                sources[k] = f"FRED ({k})"

    if ".MOVE" in cnbc_q:
        frames["MOVE"] = _overlay_live_quote(None, cnbc_q[".MOVE"])
        sources["MOVE"] = "CNBC Quote (.MOVE)"
    else:
        df = _fetch_yahoo_chart_single("^MOVE")
        if df is not None:
            frames["MOVE"] = df
            sources["MOVE"] = "Yahoo Chart v8 (^MOVE)"

    if "XAU=" in cnbc_q:
        frames["XAU"] = _overlay_live_quote(None, cnbc_q["XAU="])
        sources["XAU"] = "CNBC Spot (XAU=)"
    else:
        sq_xau = _fetch_swissquote_bbo("XAU", "USD")
        if sq_xau:
            frames["XAU"] = _overlay_live_quote(None, sq_xau)
            sources["XAU"] = "Swissquote Spot (XAU/USD)"
        else:
            df = _fetch_yahoo_chart_single("GC=F")
            if df is not None:
                frames["XAU"] = df
                sources["XAU"] = "Yahoo Chart v8 (GC=F)"

    for k, hist in frames.items():
        try:
            if not hist.empty:
                hist_closes[k] = hist["Close"]
                last = float(hist["Close"].iloc[-1])
                prev = float(hist["Close"].iloc[-2]) if len(hist) > 1 else last
                ma50 = float(hist["Close"].tail(50).mean()) if len(hist) >= 50 else None
                prev_tk = snap["tickers"].get(k, {}) or {}
                hist_hi = round(float(hist["High"].max()), 4)
                hist_lo = round(float(hist["Low"].min()), 4)
                if len(hist) >= 200 or prev_tk.get("high52") is None:
                    high52 = hist_hi
                else:
                    high52 = round(max(float(prev_tk["high52"]), hist_hi), 4)
                if len(hist) >= 200 or prev_tk.get("low52") is None:
                    low52 = hist_lo
                else:
                    low52 = round(min(float(prev_tk["low52"]), hist_lo), 4)
                snap["tickers"][k] = {
                    **prev_tk,
                    "price": round(last, 4),
                    "prev": round(prev, 4),
                    "chgPct": round((last / prev - 1) * 100, 2) if prev else 0.0,
                    "high52": high52,
                    "low52": low52,
                    "ma50": round(ma50, 4) if ma50 is not None else prev_tk.get("ma50"),
                    "asOf": str(hist.index[-1].date()),
                    "source": sources.get(k, k),
                    "quality": "current",
                }
        except Exception as e:
            print(f"[WARN] ticker {k}: {e}")

    # Build live 6-sector rotation array from yfinance
    sector_defs = [
        ("XLK", "科技"), ("XLP", "必需消费"), ("XLB", "原材料"),
        ("XLRE", "房地产"), ("XLU", "公用事业"), ("GDX", "金矿股"),
    ]
    sectors_live = []
    for sym, label in sector_defs:
        tk = snap["tickers"].get(sym)
        if tk and tk.get("price") is not None:
            sectors_live.append({
                "symbol": sym,
                "name": label,
                "price": round(float(tk["price"]), 2),
                "chgPct": round(float(tk.get("chgPct", 0.0)), 2),
                "asOf": tk.get("asOf"),
            })
    if len(sectors_live) == len(sector_defs):
        snap["sectors"] = sectors_live

    snap.setdefault("macro", {})
    if "GLD" in snap["tickers"]:
        gld_t = snap["tickers"]["GLD"]
        snap["macro"]["gldPrice"] = {
            "val": round(float(gld_t["price"]), 2),
            "prev": round(float(gld_t["prev"]), 2),
            "asOf": gld_t["asOf"],
            "source": gld_t.get("source", "Alpaca SIP (GLD)"),
            "quality": "current",
        }
    if "MOVE" in snap["tickers"]:
        mv_t = snap["tickers"]["MOVE"]
        snap["macro"]["move"] = {
            "val": round(float(mv_t["price"]), 2),
            "prev": round(float(mv_t["prev"]), 2),
            "asOf": mv_t["asOf"],
            "source": mv_t.get("source", "Yahoo Chart v8 (^MOVE)"),
            "quality": "current",
        }

    fred_map = [
        ("DGS2", "dgs2", 1, 20), ("DGS10", "dgs10", 1, 20), ("DGS30", "dgs30", 1, 20),
        ("DFII10", "dfii10", 1, 20), ("SOFR", "sofr", 1, 5), ("IORB", "iorb", 1, 5),
        ("BAMLH0A0HYM2", "hyOas", 100, 15), ("BAMLC0A0CM", "igOas", 100, 10),
        ("GVZCLS", "gvz", 1, 30), ("WTREGEN", "tga", 0.001, 10),
        ("WALCL", "walcl", 0.001, 5), ("WRESBAL", "reserves", 0.000001, 5),
        ("RRPONTSYD", "rrp", 1, 5), ("M2SL", "m2", 0.001, 5), ("WM2NS", "m2_weekly", 0.001, 5),
    ]
    fred_hist = {}
    def _fetch_one_fred(item):
        sid, key, mult, lim = item
        try:
            return sid, key, mult, fetch_fred(sid, limit=lim), None
        except Exception as exc:
            return sid, key, mult, [], exc

    with ThreadPoolExecutor(max_workers=8) as pool:
        fred_results = list(pool.map(_fetch_one_fred, fred_map))

    for sid, key, mult, obs, err in fred_results:
        if err is not None:
            print(f"[WARN] FRED {sid}: {err}")
            continue
        if obs:
            fred_hist[key] = [(o["date"], round(o["val"] * mult, 2)) for o in reversed(obs)]
            snap["macro"][key] = {
                **snap["macro"].get(key, {}),
                "val": round(obs[0]["val"] * mult, 2),
                "prev": round(obs[1]["val"] * mult, 2) if len(obs) > 1 else None,
                "asOf": obs[0]["date"],
                "source": f"FRED {sid}",
                "quality": "current",
            }
            if key == "reserves":
                snap["macro"][key]["unit"] = "T"
            elif key == "m2":
                snap["macro"][key]["unit"] = "T"
                snap["macro"][key]["asOf"] = obs[0]["date"][:7]
            elif key == "m2_weekly":
                cur_m2 = snap["macro"].get("m2") or {}
                if str(obs[0]["date"]) > str(cur_m2.get("asOf") or ""):
                    snap["macro"]["m2"] = {
                        **cur_m2,
                        "val": round(obs[0]["val"] * mult, 2),
                        "prev": round(obs[1]["val"] * mult, 2) if len(obs) > 1 else None,
                        "unit": "T",
                        "asOf": obs[0]["date"],
                        "source": "FRED WM2NS (周频M2)",
                        "quality": "current",
                    }
                snap["macro"].pop("m2_weekly", None)
            elif key == "gvz" and len(obs) >= 6:
                snap["macro"][key]["wkAgo"] = round(obs[5]["val"] * mult, 2)

    # Build live historical chart series from FRED
    snap.setdefault("series", {})
    if all(k in fred_hist for k in ("dgs2", "dgs10", "dgs30", "dfii10")):
        maps = {k: dict(fred_hist[k]) for k in ("dgs2", "dgs10", "dgs30", "dfii10")}
        common = sorted(set(maps["dgs2"]) & set(maps["dgs10"]) & set(maps["dgs30"]) & set(maps["dfii10"]))[-12:]
        if common:
            snap["series"]["yieldDates"] = common
            snap["series"]["dgs2"] = [maps["dgs2"][d] for d in common]
            snap["series"]["dgs10"] = [maps["dgs10"][d] for d in common]
            snap["series"]["dgs30"] = [maps["dgs30"][d] for d in common]
            snap["series"]["dfii10"] = [maps["dfii10"][d] for d in common]
    if "tga" in fred_hist:
        tail = fred_hist["tga"][-8:]
        snap["series"]["tgaDates"] = [d for d, _ in tail]
        snap["series"]["tgaVals"] = [v for _, v in tail]
    if "hyOas" in fred_hist:
        tail = fred_hist["hyOas"][-12:]
        snap["series"]["hyDates"] = [d for d, _ in tail]
        snap["series"]["hyVals"] = [int(round(v)) for _, v in tail]

    try:
        jgb_obj, jgb_ser = fetch_jgb10_mof()
        if jgb_obj:
            snap["macro"]["jgb10"] = jgb_obj
            snap["macro"]["jgb10Dec1"] = jgb_obj["val"]
        if jgb_ser:
            snap["series"].update(jgb_ser)
    except Exception as e:
        print(f"[WARN] Japan MOF JGB: {e}")

    try:
        fg = fetch_cnn_fear_greed()
        if fg:
            snap["macro"]["cnnFg"] = fg
    except Exception as e:
        print(f"[WARN] CNN Fear & Greed: {e}")

    try:
        gld = fetch_gld_tonnes()
        if gld:
            snap["macro"]["gldTonnes"] = gld
    except Exception as e:
        print(f"[WARN] SPDR GLD: {e}")

    try:
        cot = fetch_cftc_gold_cot()
        if cot:
            snap["macro"]["cotGold"] = cot
    except Exception as e:
        print(f"[WARN] CFTC COT Gold: {e}")

    # Automated upgrades for previously lagging / manual macro indicators
    try:
        pboc = fetch_cfets_dr_rates(snap["macro"].get("pboc"))
        if pboc:
            snap["macro"]["pboc"] = pboc
    except Exception as e:
        print(f"[WARN] CFETS DR007: {e}")

    try:
        aaii = fetch_aaii_sentiment()
        if aaii:
            snap["macro"]["aaii"] = aaii
    except Exception as e:
        print(f"[WARN] AAII XLS: {e}")

    try:
        pcr = fetch_cboe_pcr(snap["macro"].get("cboePcr"))
        if pcr:
            snap["macro"]["cboePcr"] = pcr
    except Exception as e:
        print(f"[WARN] Cboe PCR JSON: {e}")

    try:
        spy_px = (snap.get("tickers", {}).get("SPY") or {}).get("price")
        cape = fetch_shiller_cape(spy_price=float(spy_px) if spy_px else None, existing_cape=snap["macro"].get("cape"))
        if cape:
            snap["macro"]["cape"] = cape
    except Exception as e:
        print(f"[WARN] Shiller CAPE: {e}")

    try:
        buf = fetch_buffett_indicator(snap["macro"].get("buffett"))
        if buf:
            snap["macro"]["buffett"] = buf
    except Exception as e:
        print(f"[WARN] Buffett Indicator: {e}")

    try:
        ai_cds = fetch_ai_credit_proxy(snap["macro"].get("aiCds"), headers=headers)
        if ai_cds:
            snap["macro"]["aiCds"] = ai_cds
    except Exception as e:
        print(f"[WARN] AI Credit Proxy: {e}")

    # FINRA official Nov-2026 release seed if local snapshot is still on 2026-10
    cur_md = snap["macro"].get("marginDebt") or {}
    if str(cur_md.get("asOf") or "") < "2026-11":
        snap["macro"]["marginDebt"] = {
            **cur_md,
            "val": 1360.71,
            "prev": 1448.36,
            "yoyPct": 12.06,
            "momPct": -6.05,
            "asOf": "2026-11",
            "source": "FINRA Margin Statistics (Nov-26)",
            "quality": "current",
        }

    # Derived Fed Net Liquidity proxy ($T) = (WALCL - TGA - RRP) / 1000 when all three are in $B
    m = snap["macro"]
    if all(k in m and m[k].get("val") is not None for k in ("walcl", "tga", "rrp")):
        net_liq_t = round((float(m["walcl"]["val"]) - float(m["tga"]["val"]) - float(m["rrp"]["val"])) / 1000.0, 2)
        as_of_nl = max(str(m["walcl"].get("asOf", "")), str(m["tga"].get("asOf", "")), str(m["rrp"].get("asOf", "")))
        snap["macro"]["netLiq"] = {
            **snap["macro"].get("netLiq", {}),
            "val": net_liq_t,
            "asOf": as_of_nl,
            "source": "FRED (WALCL - WTREGEN - RRPONTSYD)",
            "quality": "current",
        }

    # Diagnostic gating summary (read-only fallback when local MacroStateSnapshot is not merged)
    gating = {}
    if all(k in hist_closes for k in ("HYG", "LQD", "IEF")):
        hyg_s, lqd_s, ief_s = hist_closes["HYG"], hist_closes["LQD"], hist_closes["IEF"]
        hyg_lt = bool(hyg_s.iloc[-1] < hyg_s.tail(50).mean()) if len(hyg_s) >= 50 else False
        hyg_ief = (hyg_s / ief_s).dropna()
        lqd_ief = (lqd_s / ief_s).dropna()
        hyg_ief_lt = bool(hyg_ief.iloc[-1] < hyg_ief.tail(50).mean()) if len(hyg_ief) >= 50 else False
        lqd_ief_lt = bool(lqd_ief.iloc[-1] < lqd_ief.tail(50).mean()) if len(lqd_ief) >= 50 else False
        gating["l_credit_proxy"] = {"hyg_lt_ma50": hyg_lt, "hyg_ief_lt_ma50": hyg_ief_lt, "credit_pillar_proxy_on": hyg_lt and hyg_ief_lt}
        gating["terbos_b4"] = {"hyg_ief_lt_ma50": hyg_ief_lt, "lqd_ief_lt_ma50": lqd_ief_lt, "b4_halve_tb_long": hyg_ief_lt and lqd_ief_lt}
    if "VIX" in hist_closes:
        vix_last = float(hist_closes["VIX"].iloc[-1])
        vix_diag = {"vix": round(vix_last, 4), "vix_expected_daily_move_pct": round(vix_last / 16.0, 4)}
        if "VIX3M" in hist_closes:
            vix3m_last = float(hist_closes["VIX3M"].iloc[-1])
            vix_diag["vix3m"] = round(vix3m_last, 4)
            vix_diag["term_inverted"] = bool(vix_last > vix3m_last)
        if "VIX9D" in hist_closes and vix_last > 0:
            vix9d_last = float(hist_closes["VIX9D"].iloc[-1])
            vix_diag["vix9d_vix_ratio"] = round(vix9d_last / vix_last, 4)
            vix_diag["short_gamma_spike"] = bool(vix9d_last > vix_last)
        gating["vol_gamma_diag"] = vix_diag
    if gating:
        snap["gating"] = gating

    snap["revision"] = datetime.date.today().strftime("%Y.%m.%d-auto")
    snap["generatedAtIso"] = datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
    OUT_PATH.write_text(json.dumps(snap, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Updated {OUT_PATH} -> {snap['revision']}")
    _sync_cross_asset_parquet(frames, fred_hist)


def _sync_cross_asset_parquet(frames: dict, fred_hist: dict) -> None:
    """Incrementally sync non-Yahoo monitor series into data/macro/cross_asset_daily.parquet.

    Preserves all historical rows <= 2026-12-08 bit-for-bit and only appends/updates
    newer dates from Alpaca SIP / Alpaca Crypto / ECB+CNBC / FRED GVZCLS.
    """
    pq_path = ROOT.parent / "data" / "macro" / "cross_asset_daily.parquet"
    if not pq_path.is_file():
        return
    try:
        import tempfile

        cur = pd.read_parquet(pq_path)
        cur["date"] = pd.to_datetime(cur["date"])
        cutoff_preserve = pd.Timestamp("2026-12-08")
        sym_map = {
            "AAPL": "AAPL",
            "IWM": "IWM",
            "RSP": "RSP",
            "BTC-USD": "BTC",
            "DX-Y.NYB": "DXY",
            "JPY=X": "USDJPY",
            "AUDUSD=X": "AUDUSD",
            "CADJPY=X": "CADJPY",
            "^MOVE": "MOVE",
            "GC=F": "XAU",
        }
        new_rows = []
        for pq_sym, mon_key in sym_map.items():
            df = frames.get(mon_key)
            if df is None or df.empty:
                continue
            sub = df.copy()
            sub.index = pd.to_datetime(sub.index).tz_localize(None)
            sub = sub[sub.index > cutoff_preserve]
            if sub.empty:
                continue
            c = pd.to_numeric(sub["Close"], errors="coerce")
            h = pd.to_numeric(sub["High"], errors="coerce").fillna(c) if "High" in sub.columns else c
            l = pd.to_numeric(sub["Low"], errors="coerce").fillna(c) if "Low" in sub.columns else c
            part = pd.DataFrame({
                "date": sub.index,
                "symbol": pq_sym,
                "open": c.to_numpy(dtype="float64"),
                "high": h.to_numpy(dtype="float64"),
                "low": l.to_numpy(dtype="float64"),
                "close": c.to_numpy(dtype="float64"),
                "adj_close": c.to_numpy(dtype="float64"),
                "volume": 0.0,
            }).dropna(subset=["close"])
            if not part.empty:
                new_rows.append(part)

        gvz_pts = fred_hist.get("gvz") or []
        if gvz_pts:
            g_dates = pd.to_datetime([d for d, _ in gvz_pts])
            g_vals = pd.to_numeric([v for _, v in gvz_pts], errors="coerce")
            g_df = pd.DataFrame({
                "date": g_dates,
                "symbol": "^GVZ",
                "open": g_vals,
                "high": g_vals,
                "low": g_vals,
                "close": g_vals,
                "adj_close": g_vals,
                "volume": 0.0,
            }).dropna(subset=["close"])
            g_df = g_df[g_df["date"] > cutoff_preserve]
            if not g_df.empty:
                new_rows.append(g_df)

        if not new_rows:
            return
        added = pd.concat(new_rows, ignore_index=True)
        merged = pd.concat([cur, added], ignore_index=True)
        merged["date"] = pd.to_datetime(merged["date"]).astype("datetime64[us]")
        merged = merged.drop_duplicates(["symbol", "date"], keep="last").sort_values(["symbol", "date"]).reset_index(drop=True)
        with tempfile.NamedTemporaryFile(dir=pq_path.parent, suffix=".parquet", delete=False) as tmp:
            staged = pathlib.Path(tmp.name)
        try:
            merged.to_parquet(staged, index=False, compression="snappy")
            staged.replace(pq_path)
            print(f"Synced {pq_path.name} -> max_date={merged['date'].max().date()} (+{len(added)} rows)")
        finally:
            staged.unlink(missing_ok=True)
    except Exception as exc:
        print(f"[WARN] cross_asset_daily.parquet sync skipped: {exc}")


if __name__ == "__main__":
    main()
