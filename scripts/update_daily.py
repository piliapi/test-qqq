#!/usr/bin/env python3
"""
全球宏观金融每日监控台 · 每日自动采集脚本
整合 FRED API + yfinance + SPDR GLD 官方 CSV + CNN Fear & Greed + AkShare (可选)
运行后写入 data/latest_snapshot.json，供静态网页自动加载。
"""
import datetime
import io
import json
import os
import pathlib
import xml.etree.ElementTree as ET
import zipfile
import requests
import pandas as pd
import yfinance as yf

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_PATH = ROOT / "data" / "latest_snapshot.json"
FRED_KEY = os.getenv("FRED_API_KEY", "").strip()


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


def fetch_yf(symbol: str):
    hist = yf.Ticker(symbol).history(period="1y")
    if hist.empty:
        return None
    last = float(hist["Close"].iloc[-1])
    prev = float(hist["Close"].iloc[-2]) if len(hist) > 1 else last
    ma50 = float(hist["Close"].tail(50).mean()) if len(hist) >= 50 else None
    return {
        "price": round(last, 4),
        "prev": round(prev, 4),
        "chgPct": round((last / prev - 1) * 100, 2) if prev else 0.0,
        "high52": round(float(hist["High"].max()), 4),
        "low52": round(float(hist["Low"].min()), 4),
        "ma50": round(ma50, 4) if ma50 is not None else None,
        "asOf": str(hist.index[-1].date()),
        "source": f"yfinance ({symbol})",
        "quality": "current",
    }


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


def main():
    existing = json.loads(OUT_PATH.read_text(encoding="utf-8")) if OUT_PATH.exists() else {}
    snap = existing.get("snapshot", existing) if isinstance(existing, dict) else {}

    yf_map = {
        "VOO": "VOO", "QQQ": "QQQ", "SOXX": "SOXX", "SPY": "SPY", "IWM": "IWM",
        "RSP": "RSP", "AAPL": "AAPL", "HYG": "HYG", "LQD": "LQD", "IEF": "IEF",
        "XLK": "XLK", "XLP": "XLP",
        "VIX": "^VIX", "VIX3M": "^VIX3M", "VIX9D": "^VIX9D", "VIX1D": "^VIX1D",
        "MOVE": "^MOVE", "DXY": "DX-Y.NYB", "XAU": "GC=F", "BTC": "BTC-USD",
        "USDJPY": "JPY=X", "AUDUSD": "AUDUSD=X", "CADJPY": "CADJPY=X"
    }
    snap.setdefault("tickers", {})
    hist_closes = {}
    for k, sym in yf_map.items():
        try:
            hist = yf.Ticker(sym).history(period="1y")
            if not hist.empty:
                hist_closes[k] = hist["Close"]
                last = float(hist["Close"].iloc[-1])
                prev = float(hist["Close"].iloc[-2]) if len(hist) > 1 else last
                ma50 = float(hist["Close"].tail(50).mean()) if len(hist) >= 50 else None
                snap["tickers"][k] = {
                    **snap["tickers"].get(k, {}),
                    "price": round(last, 4),
                    "prev": round(prev, 4),
                    "chgPct": round((last / prev - 1) * 100, 2) if prev else 0.0,
                    "high52": round(float(hist["High"].max()), 4),
                    "low52": round(float(hist["Low"].min()), 4),
                    "ma50": round(ma50, 4) if ma50 is not None else None,
                    "asOf": str(hist.index[-1].date()),
                    "source": f"yfinance ({symbol if False else sym})",
                    "quality": "current",
                }
        except Exception as e:
            print(f"[WARN] yfinance {sym}: {e}")

    fred_map = [
        ("DGS2", "dgs2", 1), ("DGS10", "dgs10", 1), ("DGS30", "dgs30", 1),
        ("DFII10", "dfii10", 1), ("SOFR", "sofr", 1), ("IORB", "iorb", 1),
        ("BAMLH0A0HYM2", "hyOas", 100), ("BAMLC0A0CM", "igOas", 100), ("GVZCLS", "gvz", 1),
        ("WTREGEN", "tga", 0.001), ("WALCL", "walcl", 0.001), ("RRPONTSYD", "rrp", 1),
    ]
    snap.setdefault("macro", {})
    for sid, key, mult in fred_map:
        try:
            obs = fetch_fred(sid, limit=5)
            if obs:
                snap["macro"][key] = {
                    **snap["macro"].get(key, {}),
                    "val": round(obs[0]["val"] * mult, 2),
                    "prev": round(obs[1]["val"] * mult, 2) if len(obs) > 1 else None,
                    "asOf": obs[0]["date"],
                    "source": f"FRED {sid}",
                    "quality": "current",
                }
        except Exception as e:
            print(f"[WARN] FRED {sid}: {e}")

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


if __name__ == "__main__":
    main()
