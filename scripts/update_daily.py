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
import xml.etree.ElementTree as ET
import zipfile
import requests
import pandas as pd
import yfinance as yf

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


def main():
    existing = json.loads(OUT_PATH.read_text(encoding="utf-8")) if OUT_PATH.exists() else {}
    snap = existing.get("snapshot", existing) if isinstance(existing, dict) else {}

    yf_map = {
        "VOO": "VOO", "QQQ": "QQQ", "SOXX": "SOXX", "SPY": "SPY", "IWM": "IWM",
        "RSP": "RSP", "AAPL": "AAPL", "HYG": "HYG", "LQD": "LQD", "IEF": "IEF",
        "XLK": "XLK", "XLP": "XLP", "XLB": "XLB", "XLRE": "XLRE", "XLU": "XLU",
        "GDX": "GDX", "GLD": "GLD",
        "VIX": "^VIX", "VIX3M": "^VIX3M", "VIX9D": "^VIX9D", "VIX1D": "^VIX1D",
        "MOVE": "^MOVE", "DXY": "DX-Y.NYB", "XAU": "GC=F", "BTC": "BTC-USD",
        "USDJPY": "JPY=X", "AUDUSD": "AUDUSD=X", "CADJPY": "CADJPY=X"
    }
    snap.setdefault("tickers", {})
    hist_closes = {}
    try:
        dl = yf.download(
            list(yf_map.values()),
            period="1y",
            group_by="ticker",
            threads=True,
            progress=False,
            auto_adjust=False,
        )
    except Exception as e:
        print(f"[WARN] yf.download batch failed: {e}")
        dl = None

    for k, sym in yf_map.items():
        try:
            if dl is not None and sym in dl.columns.get_level_values(0):
                hist = dl[sym].dropna(subset=["Close"])
            else:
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
                    "source": f"yfinance ({sym})",
                    "quality": "current",
                }
        except Exception as e:
            print(f"[WARN] yfinance {sym}: {e}")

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
            "source": "yfinance (GLD)",
            "quality": "current",
        }
    if "MOVE" in snap["tickers"]:
        mv_t = snap["tickers"]["MOVE"]
        snap["macro"]["move"] = {
            "val": round(float(mv_t["price"]), 2),
            "prev": round(float(mv_t["prev"]), 2),
            "asOf": mv_t["asOf"],
            "source": "yfinance (^MOVE)",
            "quality": "current",
        }

    fred_map = [
        ("DGS2", "dgs2", 1, 20), ("DGS10", "dgs10", 1, 20), ("DGS30", "dgs30", 1, 20),
        ("DFII10", "dfii10", 1, 20), ("SOFR", "sofr", 1, 5), ("IORB", "iorb", 1, 5),
        ("BAMLH0A0HYM2", "hyOas", 100, 15), ("BAMLC0A0CM", "igOas", 100, 10),
        ("GVZCLS", "gvz", 1, 10), ("WTREGEN", "tga", 0.001, 10),
        ("WALCL", "walcl", 0.001, 5), ("WRESBAL", "reserves", 0.000001, 5),
        ("RRPONTSYD", "rrp", 1, 5), ("M2SL", "m2", 0.001, 5),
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
