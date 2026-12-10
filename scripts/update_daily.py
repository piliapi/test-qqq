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
    url = "https://www.spdrgoldshares.com/assets/dynamic/GLD/GLD_US_archive_EN.csv"
    r = requests.get(url, timeout=20, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    lines = [ln for ln in r.text.splitlines() if "," in ln]
    header_idx = next((i for i, ln in enumerate(lines) if "Date" in ln and "Tonnes" in ln), None)
    if header_idx is None:
        return None
    df = pd.read_csv(io.StringIO("\n".join(lines[header_idx:])))
    tonnes_col = [c for c in df.columns if "Tonnes" in c][0]
    df = df.dropna(subset=[tonnes_col])
    latest = df.iloc[-1]
    prev = df.iloc[-2] if len(df) > 1 else latest
    return {
        "val": round(float(latest[tonnes_col]), 2),
        "prev": round(float(prev[tonnes_col]), 2),
        "asOf": str(latest["Date"]),
        "source": "SPDR Gold Shares CSV",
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
