#!/usr/bin/env python3
"""
Market Liquidity Monitor — Zero-Dependency Data Pipeline & Dashboard Builder.

Fetches live official public liquidity data across a 5-layer framework:
  1. Fed Balance Sheet & Base Liquidity (FRED H.4.1, U.S. Treasury DTS daily TGA, NY Fed SOMA/SRF/ON RRP)
  2. Repo & Money-Market Plumbing (NY Fed SOFR/EFFR/TGCR/BGCR + Primary Dealers, OFR STFM, FRED CP/T-Bill)
  3. Broad Money, Bank Credit & MMF Cash Pools (FRED M2/M2V/H.8/SLOOS/MMF, OFR MMF holdings)
  4. Global Central Bank & G5 Broad Money (FRED ECB/BoJ/FX, ECB M3 API, BoJ M2 API, BoE M4/Reserves,
     PBOC/EastMoney China M2/M1, DefiLlama USD Stablecoins)
  5. Collateral Multiplier, Stress & Market Depth (Yahoo MOVE/VIX/VIX3M/DXY/SPX/GLD/BTC/SPY/TLT/HYG,
     OFR Financial Stress Index CSV, Chicago Fed NFCI/ANFCI, St. Louis Fed STLFSI4, ICE BofA OAS)

Outputs:
  - data/liquidity_data.json
  - data/weekly_email.html (Gmail-ready inline-CSS weekly briefing)
  - index.html
  - market_liquidity_dashboard.html (identical offline-shareable copy)
"""

from __future__ import annotations

import argparse
import bisect
import concurrent.futures
import csv
import datetime as dt
import html as html_lib
import http.server
import io
import json
import math
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

START_DATE = "2006-01-01"
SPINE_START = "2008-01-04"
REPO_OWNER = "msmwong"
REPO_NAME = "market-liquidity-dashboard"
WORKFLOW_FILE = "update.yml"
DASHBOARD_URL = f"https://{REPO_OWNER}.github.io/{REPO_NAME}/"

FRED_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cosd={start_date}"
FRED_API_URL = (
    "https://api.stlouisfed.org/fred/series/observations"
    "?series_id={series_id}&observation_start={start_date}&api_key={api_key}&file_type=json"
)
TREASURY_DTS_URL = (
    "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/"
    "v1/accounting/dts/operating_cash_balance"
    "?filter=record_date:gte:2018-01-01&sort=record_date&page[size]=10000&page[number]={page}"
)
NYFED_RATE_URL = "https://markets.newyorkfed.org/api/rates/{kind}/{code}/search.json?startDate={start_date}"
NYFED_REPO_URL = "https://markets.newyorkfed.org/api/rp/results/search.json?startDate=2021-07-01"
NYFED_RRP_URL = "https://markets.newyorkfed.org/api/rp/results/search.json?startDate=2015-01-01"
NYFED_SOMA_URL = "https://markets.newyorkfed.org/api/soma/summary.json"
NYFED_PD_URL = "https://markets.newyorkfed.org/api/pd/get/{keyid}.json"

OFR_FSI_URL = "https://www.financialresearch.gov/financial-stress-index/data/fsi.csv"
OFR_STFM_URL = "https://data.financialresearch.gov/v1/series/timeseries?mnemonic={mnemonic}&start_date={start_date}"

ECB_M3_URL = (
    "https://data-api.ecb.europa.eu/service/data/BSI/M.U2.Y.V.M30.X.1.U2.2300.Z01.E"
    "?startPeriod=2006-01&format=csvdata"
)
BOJ_M2_URL = (
    "https://www.stat-search.boj.or.jp/api/v1/getDataCode"
    "?format=csv&lang=en&db=MD02&code=MAM1NAM2M2MO&startDate=200601"
)
BOE_IADB_URL = (
    "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp"
    "?csv.x=yes&Datefrom=01/Jan/2006&Dateto=now&SeriesCodes=LPMAUYN,RPWB55A&CSVF=TN&UsingCodes=Y"
)
EASTMONEY_CN_M2_URL = (
    "https://datacenter-web.eastmoney.com/api/data/v1/get"
    "?reportName=RPT_ECONOMY_CURRENCY_SUPPLY"
    "&columns=REPORT_DATE,BASIC_CURRENCY,BASIC_CURRENCY_SAME,CURRENCY,CURRENCY_SAME"
    "&pageSize=300&sortColumns=REPORT_DATE&sortTypes=-1"
)
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?range={range_str}&interval=1d"
DEFILLAMA_STABLES_URL = "https://stablecoins.llama.fi/stablecoincharts/all"

FRED_SERIES: Dict[str, str] = {
    # Pillar 1: Fed Balance Sheet & Reserves
    "WALCL": "Fed Total Assets ($M)",
    "WRESBAL": "Reserve Balances with Fed Banks ($M)",
    "WTREGEN": "Treasury General Account Weekly ($M)",
    "RRPONTSYD": "ON RRP Facility Daily ($B)",
    "TREAST": "SOMA US Treasuries ($M)",
    "WSHOMCB": "SOMA MBS ($M)",
    "WORAL": "Fed Repo / SRF Weekly ($M)",
    "WLCFLPCL": "Discount Window Primary Credit ($M)",
    "SWPT": "Central Bank Liquidity Swaps ($M)",
    "GDP": "Nominal GDP Quarterly ($B)",
    # Pillar 2: Rates & Funding Spreads
    "IORB": "Interest on Reserve Balances (%)",
    "IOER": "Interest on Excess Reserves pre-Jul 2021 (%)",
    "DCPF3M": "3M AA Financial CP (%)",
    "DCPN3M": "3M AA Non-Financial CP (%)",
    "DTB3": "3M Treasury Bill (%)",
    "T10Y2Y": "10Y-2Y Treasury Spread (%)",
    # Pillar 3: Broad Money, Bank Credit & MMFs
    "M2SL": "US M2 Money Supply ($B)",
    "M2V": "US M2 Velocity",
    "TOTBKCR": "Commercial Bank Credit ($B)",
    "DPSACBW027SBOG": "Commercial Bank Deposits ($B)",
    "BUSLOANS": "C&I Loans ($B)",
    "DRTSCILM": "SLOOS Net % Tightening C&I",
    "MMMFFAQ027S": "Total MMF Assets Flow of Funds ($M)",
    "WRMFNS": "Retail MMF Assets Weekly ($B)",
    # Pillar 4: Global CB & FX
    "ECBASSETSW": "ECB Total Assets (EUR M)",
    "JPNASSETS": "BoJ Total Assets (100M JPY)",
    "DEXUSEU": "USD per EUR",
    "DEXJPUS": "JPY per USD",
    "DEXCHUS": "CNY per USD",
    "DEXUSUK": "USD per GBP",
    "DTWEXBGS": "Broad Trade-Weighted USD",
    # Pillar 5: Financial Conditions, Stress & Credit Spreads
    "NFCI": "Chicago Fed NFCI",
    "ANFCI": "Chicago Fed Adjusted NFCI",
    "NFCILEVERAGE": "NFCI Leverage Subindex",
    "NFCICREDIT": "NFCI Credit Subindex",
    "NFCIRISK": "NFCI Risk Subindex",
    "STLFSI4": "St. Louis Fed Financial Stress Index",
    "BAMLH0A0HYM2": "US High Yield OAS (%)",
    "BAMLC0A0CM": "US Investment Grade OAS (%)",
    "BAMLH0A3HYC": "US CCC & Lower OAS (%)",
    "USREC": "NBER Recession Indicator",
}

OFR_STFM_SERIES: Dict[str, str] = {
    "REPO-DVP_AR_OO-P": "dvp_rate",
    "REPO-GCF_AR_OO-P": "gcf_rate",
    "REPO-TRI_AR_OO-P": "tri_rate",
    "REPO-DVP_TV_TOT-P": "dvp_vol",
    "REPO-GCF_TV_TOT-P": "gcf_vol",
    "REPO-TRI_TV_TOT-P": "tri_vol",
    "MMF-MMF_TOT-M": "mmf_tot",
    "MMF-MMF_RP_TOT-M": "mmf_repo_tot",
    "MMF-MMF_RP_wFR-M": "mmf_rrp",
    "MMF-MMF_T_TOT-M": "mmf_tsy",
}

YAHOO_SYMBOLS: Dict[str, Tuple[str, str]] = {
    "move": ("%5EMOVE", "20y"),
    "vix": ("%5EVIX", "20y"),
    "vix3m": ("%5EVIX3M", "20y"),
    "dxy": ("DX-Y.NYB", "20y"),
    "spx": ("%5EGSPC", "20y"),
    "gld": ("GLD", "20y"),
    "btc": ("BTC-USD", "15y"),
    "spy": ("SPY", "20y"),
    "tlt": ("TLT", "20y"),
    "hyg": ("HYG", "20y"),
}

PILLAR_WEIGHTS: Dict[str, float] = {
    "fed": 0.25,
    "repo": 0.20,
    "money": 0.15,
    "global": 0.20,
    "stress": 0.20,
}

# Fixed FX anchor for Constant-FX Central Bank Balance Sheet index (2020-01-01 baseline)
CONST_FX_REF_DATE = "2020-01-03"


# =========================== UTILITIES & HTTP ===========================

def rnum(val: Optional[float], digits: int = 2) -> Optional[float]:
    if val is None or not isinstance(val, (int, float)) or not math.isfinite(val):
        return None
    res = round(float(val), digits)
    return 0.0 if res == 0.0 else res


def parse_iso(iso: str) -> dt.date:
    return dt.date.fromisoformat(iso[:10])


def add_days(iso: str, days: int) -> str:
    return (parse_iso(iso) + dt.timedelta(days=days)).isoformat()


def mean_std(vals: List[float]) -> Tuple[Optional[float], Optional[float]]:
    n = len(vals)
    if n < 2:
        return None, None
    mu = sum(vals) / n
    var = sum((x - mu) ** 2 for x in vals) / (n - 1)
    sd = math.sqrt(var)
    return mu, sd


def fetch_bytes(
    url: str,
    timeout: int = 30,
    label: str = "",
    user_agent: Optional[str] = None,
    prefer_http1: bool = False,
) -> Tuple[bytes, str]:
    """Fetch bytes via curl -g (HTTP/2 <-> HTTP/1.1 with retries), falling back to urllib."""
    curl_bin = shutil.which("curl")
    errors: List[str] = []

    if curl_bin:
        if prefer_http1:
            attempts = [
                ("--http1.1", "curl/http1.1", 1, 1.5),
                ("--http1.1", "curl/http1.1", 2, 3.0),
                ("--http2", "curl/http2", 1, 0.0),
            ]
        else:
            attempts = [
                ("--http2", "curl/http2", 1, 1.0),
                ("--http1.1", "curl/http1.1", 1, 2.0),
                ("--http1.1", "curl/http1.1", 2, 0.0),
            ]
        for proto_flag, transport, attempt, delay in attempts:
            cmd = [
                curl_bin,
                "-g",
                "-fsSL",
                proto_flag,
                "--connect-timeout",
                "10",
                "--max-time",
                str(timeout),
            ]
            if user_agent:
                cmd.extend(["-A", user_agent])
            cmd.append(url)
            try:
                proc = subprocess.run(cmd, capture_output=True, timeout=timeout + 5)
            except subprocess.TimeoutExpired:
                errors.append(f"{transport}#{attempt}: timeout")
                if delay > 0:
                    time.sleep(delay)
                continue
            if proc.returncode == 0 and proc.stdout:
                return proc.stdout, transport
            err = (proc.stderr.decode("utf-8", errors="replace") if proc.stderr else f"exit {proc.returncode}").strip()
            errors.append(f"{transport}#{attempt}: {err[:100]}")
            if delay > 0:
                time.sleep(delay)

    headers = {"User-Agent": user_agent} if user_agent else {}
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = resp.read()
            if data:
                return data, "urllib"
    except Exception as exc:
        errors.append(f"urllib: {exc}")

    raise RuntimeError(f"Failed to fetch {label or url}: " + " | ".join(errors))


def fetch_text(
    url: str,
    timeout: int = 30,
    label: str = "",
    prefer_http1: bool = False,
    user_agent: Optional[str] = None,
) -> Tuple[str, str]:
    raw, transport = fetch_bytes(url, timeout=timeout, label=label, user_agent=user_agent, prefer_http1=prefer_http1)
    return raw.decode("utf-8", errors="replace"), transport


def fetch_json(
    url: str,
    timeout: int = 30,
    label: str = "",
    prefer_http1: bool = False,
    user_agent: Optional[str] = None,
) -> Tuple[Any, str]:
    txt, transport = fetch_text(url, timeout=timeout, label=label, prefer_http1=prefer_http1, user_agent=user_agent)
    return json.loads(txt), transport


def parse_fred_csv(csv_text: str) -> List[Tuple[str, float]]:
    rows: List[Tuple[str, float]] = []
    reader = csv.reader(io.StringIO(csv_text))
    header = next(reader, None)
    if not header or len(header) < 2:
        return rows
    for row in reader:
        if len(row) < 2:
            continue
        d = row[0].strip()
        v = row[1].strip()
        if not d or not v or v == ".":
            continue
        try:
            fv = float(v)
            if math.isfinite(fv):
                rows.append((d, fv))
        except ValueError:
            continue
    rows.sort(key=lambda x: x[0])
    return rows


def fetch_fred_series(series_id: str, start_date: str = START_DATE, timeout: int = 25) -> Tuple[List[Tuple[str, float]], str]:
    api_key = os.environ.get("FRED_API_KEY", "").strip()
    if api_key:
        try:
            url = FRED_API_URL.format(series_id=series_id, start_date=start_date, api_key=urllib.parse.quote(api_key))
            data, _ = fetch_json(url, timeout=timeout, label=f"FRED API {series_id}")
            obs = []
            for item in data.get("observations", []):
                v = str(item.get("value", "")).strip()
                if not v or v == ".":
                    continue
                try:
                    fv = float(v)
                    if math.isfinite(fv):
                        obs.append((item["date"], fv))
                except ValueError:
                    continue
            if obs:
                obs.sort(key=lambda x: x[0])
                return obs, "fred_api"
        except Exception:
            pass
    url = FRED_CSV_URL.format(series_id=series_id, start_date=start_date)
    txt, transport = fetch_text(url, timeout=timeout, label=f"FRED {series_id}", prefer_http1=False, user_agent=None)
    rows = parse_fred_csv(txt)
    if not rows:
        raise RuntimeError(f"Empty FRED CSV for {series_id}")
    return rows, transport


# =========================== FEED FETCHERS ===========================

def _safe_float(v: Any) -> Optional[float]:
    if v in (None, "", "NA", "N/A", "."):
        return None
    try:
        fv = float(v)
        return fv if math.isfinite(fv) else None
    except (ValueError, TypeError):
        return None


def fetch_nyfed_rates(kind: str, code: str, start_date: str) -> Tuple[List[Dict[str, Any]], str]:
    url = NYFED_RATE_URL.format(kind=kind, code=code, start_date=start_date)
    j, transport = fetch_json(url, timeout=30, label=f"NYFed {code.upper()}")
    out: List[Dict[str, Any]] = []
    for r in j.get("refRates", []):
        d = r.get("effectiveDate")
        rate = _safe_float(r.get("percentRate"))
        if not d or rate is None:
            continue
        out.append({
            "date": d,
            "rate": rate,
            "p1": _safe_float(r.get("percentPercentile1")),
            "p25": _safe_float(r.get("percentPercentile25")),
            "p75": _safe_float(r.get("percentPercentile75")),
            "p99": _safe_float(r.get("percentPercentile99")),
            "vol": _safe_float(r.get("volumeInBillions")),
        })
    out.sort(key=lambda x: x["date"])
    return out, transport


def fetch_nyfed_srf() -> Tuple[List[Tuple[str, float]], str]:
    j, transport = fetch_json(NYFED_REPO_URL, timeout=35, label="NYFed SRF/Repo")
    by_date: Dict[str, float] = {}
    for op in j.get("repo", {}).get("operations", []):
        d = op.get("operationDate")
        if not d or op.get("operationType") != "Repo":
            continue
        famt = (_safe_float(op.get("totalAmtAccepted")) or 0.0) / 1e9  # Dollars -> $B
        by_date[d] = by_date.get(d, 0.0) + famt
    rows = sorted(by_date.items(), key=lambda x: x[0])
    return rows, transport


def fetch_nyfed_rrp() -> Tuple[List[Dict[str, Any]], str]:
    j, transport = fetch_json(NYFED_RRP_URL, timeout=40, label="NYFed ON RRP")
    by_date: Dict[str, Dict[str, Any]] = {}
    for op in j.get("repo", {}).get("operations", []):
        d = op.get("operationDate")
        if not d or op.get("operationType") != "Reverse Repo" or op.get("term") != "Overnight":
            continue
        amt = (_safe_float(op.get("totalAmtAccepted")) or 0.0) / 1e9  # Dollars -> $B
        cpty = op.get("acceptedCpty") or op.get("participatingCpty") or 0
        award_rate = None
        details = op.get("details") or []
        if details:
            ar = details[0].get("percentAwardRate")
            if ar is None:
                ar = details[0].get("percentOfferingRate")
            award_rate = _safe_float(ar)
        if d not in by_date or amt >= by_date[d]["amt_b"]:
            by_date[d] = {"date": d, "amt_b": amt, "cpty": int(cpty or 0), "award_rate": award_rate}
    rows = [by_date[k] for k in sorted(by_date.keys())]
    return rows, transport


def fetch_nyfed_soma() -> Tuple[List[Dict[str, Any]], str]:
    j, transport = fetch_json(NYFED_SOMA_URL, timeout=30, label="NYFed SOMA")
    out: List[Dict[str, Any]] = []
    for r in j.get("soma", {}).get("summary", []):
        d = r.get("asOfDate")
        if not d or d < "2006-01-01":
            continue

        def _t(key: str) -> float:
            raw = r.get(key)
            if raw in (None, ""):
                return 0.0
            try:
                return float(raw) / 1e12  # Dollars -> $T
            except (ValueError, TypeError):
                return 0.0

        bills = _t("bills")
        notes = _t("notesbonds")
        frn = _t("frn")
        tips = _t("tips")
        mbs = _t("mbs") + _t("cmbs")
        agencies = _t("agencies")
        tsy = bills + notes + frn + tips
        total = _t("total") or (tsy + mbs + agencies)
        out.append({
            "date": d,
            "bills": rnum(bills, 4),
            "coupons": rnum(notes + frn + tips, 4),
            "tsy": rnum(tsy, 4),
            "mbs": rnum(mbs, 4),
            "agencies": rnum(agencies, 4),
            "total": rnum(total, 4),
        })
    out.sort(key=lambda x: x["date"])
    return out, transport


def fetch_nyfed_pd(keyid: str) -> Tuple[List[Tuple[str, float]], str]:
    j, transport = fetch_json(NYFED_PD_URL.format(keyid=keyid), timeout=30, label=f"NYFed PD {keyid}")
    by_date: Dict[str, float] = {}
    for r in j.get("pd", {}).get("timeseries", []):
        d = r.get("asofdate")
        v = r.get("value")
        if not d or v in (None, "", "*"):
            continue
        try:
            fv = float(v) / 1e3  # $M -> $B
            if math.isfinite(fv):
                by_date[d] = fv
        except (ValueError, TypeError):
            continue
    return sorted(by_date.items(), key=lambda x: x[0]), transport


def fetch_treasury_tga() -> Tuple[List[Tuple[str, float]], str]:
    by_date: Dict[str, float] = {}
    transport = "curl/http1.1"
    page = 1
    total_pages = 1
    while page <= total_pages and page <= 10:
        url = TREASURY_DTS_URL.format(page=page)
        j, transport = fetch_json(url, timeout=35, label=f"Treasury DTS p{page}", prefer_http1=True)
        meta = j.get("meta", {})
        total_pages = int(meta.get("total-pages", 1) or 1)
        for row in j.get("data", []):
            d = row.get("record_date")
            acct = (row.get("account_type") or "").strip()
            if not d:
                continue
            val_str = None
            if acct == "Treasury General Account (TGA) Closing Balance":
                # Post-April 2022 DTS quirk: closing balance appears in open_today_bal while close_today_bal is null
                val_str = row.get("close_today_bal") if row.get("close_today_bal") not in (None, "", "null") else row.get("open_today_bal")
            elif acct == "Federal Reserve Account":
                val_str = row.get("close_today_bal") if row.get("close_today_bal") not in (None, "", "null") else row.get("open_today_bal")
            else:
                continue
            if val_str in (None, "", "null"):
                continue
            try:
                fv = float(val_str) / 1e3  # $M -> $B
                if math.isfinite(fv) and fv >= 0:
                    by_date[d] = fv
            except (ValueError, TypeError):
                continue
        page += 1
    rows = sorted(by_date.items(), key=lambda x: x[0])
    if not rows:
        raise RuntimeError("No Treasury DTS TGA rows parsed")
    return rows, transport


def fetch_ofr_fsi() -> Tuple[List[Dict[str, Any]], str]:
    txt, transport = fetch_text(OFR_FSI_URL, timeout=30, label="OFR FSI CSV")
    out: List[Dict[str, Any]] = []
    reader = csv.DictReader(io.StringIO(txt))
    for row in reader:
        d = (row.get("Date") or "").strip()
        if not d or d < START_DATE:
            continue

        def _f(col: str) -> Optional[float]:
            s = (row.get(col) or "").strip()
            if not s:
                return None
            try:
                fv = float(s)
                return rnum(fv, 3) if math.isfinite(fv) else None
            except ValueError:
                return None

        fsi = _f("OFR FSI")
        if fsi is None:
            continue
        out.append({
            "date": d,
            "fsi": fsi,
            "credit": _f("Credit"),
            "equity_val": _f("Equity valuation"),
            "safe_assets": _f("Safe assets"),
            "funding": _f("Funding"),
            "volatility": _f("Volatility"),
            "us": _f("United States"),
            "oae": _f("Other advanced economies"),
            "em": _f("Emerging markets"),
        })
    out.sort(key=lambda x: x["date"])
    return out, transport


def fetch_ofr_stfm_series(mnemonic: str, start_date: str = "2018-05-01") -> Tuple[List[Tuple[str, float]], str]:
    url = OFR_STFM_URL.format(mnemonic=mnemonic, start_date=start_date)
    j, transport = fetch_json(url, timeout=30, label=f"OFR STFM {mnemonic}")
    out: List[Tuple[str, float]] = []
    if isinstance(j, list):
        for pair in j:
            if not isinstance(pair, list) or len(pair) < 2:
                continue
            d, v = pair[0], pair[1]
            if not d or v is None:
                continue
            try:
                fv = float(v)
                if math.isfinite(fv):
                    out.append((str(d)[:10], fv))
            except (ValueError, TypeError):
                continue
    out.sort(key=lambda x: x[0])
    return out, transport


def fetch_ecb_m3() -> Tuple[List[Tuple[str, float]], str]:
    # ECB API works reliably on HTTP/2 (~13-15s for history)
    txt, transport = fetch_text(ECB_M3_URL, timeout=45, label="ECB M3", prefer_http1=False)
    rows: List[Tuple[str, float]] = []
    reader = csv.DictReader(io.StringIO(txt))
    for r in reader:
        tp = (r.get("TIME_PERIOD") or "").strip()
        ov = (r.get("OBS_VALUE") or "").strip()
        if not tp or not ov:
            continue
        iso = f"{tp}-01" if len(tp) == 7 else tp[:10]
        try:
            fv = float(ov)  # EUR Millions
            if math.isfinite(fv) and fv > 0:
                rows.append((iso, fv))
        except ValueError:
            continue
    rows.sort(key=lambda x: x[0])
    if not rows:
        raise RuntimeError("No ECB M3 rows parsed")
    return rows, transport


def fetch_boj_m2() -> Tuple[List[Tuple[str, float]], str]:
    txt, transport = fetch_text(BOJ_M2_URL, timeout=30, label="BoJ M2")
    rows: List[Tuple[str, float]] = []
    reader = csv.reader(io.StringIO(txt))
    for r in reader:
        if len(r) < 8 or r[0].strip() != "MAM1NAM2M2MO":
            continue
        ym = r[6].strip()
        val_s = r[7].strip()
        if len(ym) != 6 or not val_s:
            continue
        iso = f"{ym[:4]}-{ym[4:6]}-01"
        try:
            fv = float(val_s)  # 100M JPY
            if math.isfinite(fv) and fv > 0:
                rows.append((iso, fv))
        except ValueError:
            continue
    rows.sort(key=lambda x: x[0])
    if not rows:
        raise RuntimeError("No BoJ M2 rows parsed")
    return rows, transport


def fetch_boe_iadb() -> Tuple[List[Tuple[str, float]], List[Tuple[str, float]], str]:
    txt, transport = fetch_text(BOE_IADB_URL, timeout=30, label="BoE IADB")
    m4: List[Tuple[str, float]] = []
    res: List[Tuple[str, float]] = []
    reader = csv.DictReader(io.StringIO(txt))
    for r in reader:
        ds = (r.get("DATE") or "").strip()
        if not ds:
            continue
        try:
            iso = dt.datetime.strptime(ds, "%d %b %Y").date().isoformat()
        except ValueError:
            continue
        v_m4 = (r.get("LPMAUYN") or "").strip()
        v_res = (r.get("RPWB55A") or "").strip()
        if v_m4:
            try:
                fv = float(v_m4)  # GBP M
                if math.isfinite(fv) and fv > 0:
                    m4.append((iso, fv))
            except ValueError:
                pass
        if v_res:
            try:
                fv = float(v_res)  # GBP M
                if math.isfinite(fv) and fv > 0:
                    res.append((iso, fv))
            except ValueError:
                pass
    m4.sort(key=lambda x: x[0])
    res.sort(key=lambda x: x[0])
    if not m4:
        raise RuntimeError("No BoE M4 rows parsed")
    return m4, res, transport


def fetch_china_m2() -> Tuple[List[Dict[str, Any]], str]:
    j, transport = fetch_json(EASTMONEY_CN_M2_URL, timeout=30, label="China M2/M1 (PBOC/EastMoney)")
    data = (j.get("result") or {}).get("data") or []
    out: List[Dict[str, Any]] = []
    for r in data:
        rd = (r.get("REPORT_DATE") or "")[:10]
        m2 = r.get("BASIC_CURRENCY")
        if not rd or m2 is None:
            continue
        try:
            out.append({
                "date": rd,
                "m2_100m_cny": float(m2),
                "m2_yoy": float(r["BASIC_CURRENCY_SAME"]) if r.get("BASIC_CURRENCY_SAME") is not None else None,
                "m1_100m_cny": float(r["CURRENCY"]) if r.get("CURRENCY") is not None else None,
                "m1_yoy": float(r["CURRENCY_SAME"]) if r.get("CURRENCY_SAME") is not None else None,
            })
        except (ValueError, TypeError):
            continue
    out.sort(key=lambda x: x["date"])
    if not out:
        raise RuntimeError("No China M2 rows parsed")
    return out, transport


def fetch_yahoo_ohlcv(symbol_enc: str, range_str: str = "20y") -> Tuple[List[Dict[str, Any]], str]:
    url = YAHOO_CHART_URL.format(symbol=symbol_enc, range_str=range_str)
    j, transport = fetch_json(url, timeout=25, label=f"Yahoo {symbol_enc}", user_agent="Mozilla/5.0")
    res = ((j.get("chart") or {}).get("result") or [None])[0]
    if not res:
        raise RuntimeError(f"Empty Yahoo result for {symbol_enc}")
    meta = res.get("meta") or {}
    timestamps = res.get("timestamp") or []
    quote = ((res.get("indicators") or {}).get("quote") or [{}])[0]
    closes = quote.get("close") or []
    volumes = quote.get("volume") or []

    by_date: Dict[str, Dict[str, Any]] = {}
    for i, ts in enumerate(timestamps):
        if ts is None:
            continue
        d = dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).date().isoformat()
        c = closes[i] if i < len(closes) else None
        v = volumes[i] if i < len(volumes) else None
        if c is None or not math.isfinite(float(c)):
            continue
        by_date[d] = {
            "date": d,
            "close": float(c),
            "volume": float(v) if (v is not None and math.isfinite(float(v)) and float(v) > 0) else None,
        }

    # Recover latest session close from regularMarketPrice if last bar was null
    rmp = meta.get("regularMarketPrice")
    rmt = meta.get("regularMarketTime")
    if rmp is not None and rmt is not None and math.isfinite(float(rmp)):
        rm_date = dt.datetime.fromtimestamp(rmt, tz=dt.timezone.utc).date().isoformat()
        if rm_date not in by_date:
            by_date[rm_date] = {"date": rm_date, "close": float(rmp), "volume": None}

    rows = [by_date[k] for k in sorted(by_date.keys()) if k >= START_DATE]
    if not rows:
        raise RuntimeError(f"No Yahoo OHLCV rows for {symbol_enc}")
    return rows, transport


def fetch_defillama_stablecoins() -> Tuple[List[Dict[str, Any]], str]:
    j, transport = fetch_json(DEFILLAMA_STABLES_URL, timeout=35, label="DefiLlama Stablecoins")
    out: List[Dict[str, Any]] = []
    if isinstance(j, list):
        for r in j:
            ts = r.get("date")
            circ = r.get("totalCirculatingUSD") or {}
            if ts is None or not isinstance(circ, dict):
                continue
            d = dt.datetime.fromtimestamp(int(ts), tz=dt.timezone.utc).date().isoformat()
            usd_peg = float(circ.get("peggedUSD") or 0.0) / 1e9  # Dollars -> $B
            all_peg = sum(float(v or 0.0) for v in circ.values() if isinstance(v, (int, float))) / 1e9
            if usd_peg > 0:
                out.append({"date": d, "usd_b": rnum(usd_peg, 2), "all_b": rnum(all_peg, 2)})
    out.sort(key=lambda x: x["date"])
    if not out:
        raise RuntimeError("No DefiLlama stablecoin rows parsed")
    return out, transport


# =========================== CAUSAL TIME-SERIES HELPERS ===========================

class CausalSeries:
    """Point-in-time series with realistic publication lag enforcement."""

    def __init__(self, obs: List[Tuple[str, float]], lag_days: int = 0):
        shifted: List[Tuple[str, float]] = []
        for d, v in obs:
            if v is None or not math.isfinite(v):
                continue
            eff = add_days(d, lag_days) if lag_days else d[:10]
            shifted.append((eff, float(v)))
        shifted.sort(key=lambda x: x[0])
        # Deduplicate keeping last value per effective date
        dedup: Dict[str, float] = {}
        for eff, v in shifted:
            dedup[eff] = v
        self.dates = sorted(dedup.keys())
        self.values = [dedup[d] for d in self.dates]

    def at(self, query_date: str) -> Optional[float]:
        if not self.dates:
            return None
        idx = bisect.bisect_right(self.dates, query_date) - 1
        return self.values[idx] if idx >= 0 else None

    def latest(self) -> Tuple[Optional[str], Optional[float]]:
        if not self.dates:
            return None, None
        return self.dates[-1], self.values[-1]


def build_friday_spine(start_iso: str, end_iso: str) -> List[str]:
    cur = parse_iso(start_iso)
    while cur.weekday() != 4:  # Friday
        cur += dt.timedelta(days=1)
    end_d = parse_iso(end_iso)
    out: List[str] = []
    while cur <= end_d:
        out.append(cur.isoformat())
        cur += dt.timedelta(days=7)
    return out


def pct_chg(cur: Optional[float], prev: Optional[float]) -> Optional[float]:
    if cur is None or prev is None or prev == 0 or not math.isfinite(cur) or not math.isfinite(prev):
        return None
    return (cur / prev - 1.0) * 100.0


def rolling_mean_list(vals: List[Optional[float]], window: int) -> List[Optional[float]]:
    out: List[Optional[float]] = []
    for i in range(len(vals)):
        seg = [v for v in vals[max(0, i - window + 1):i + 1] if v is not None and math.isfinite(v)]
        out.append(sum(seg) / len(seg) if seg else None)
    return out


def causal_score_series(
    values: List[Optional[float]],
    higher_is_easier: bool = True,
    window: int = 260,
    min_obs: int = 78,
) -> Tuple[List[Optional[float]], List[Optional[float]]]:
    """
    Strictly causal trailing-window Z-score mapped to 0-100 liquidity score.
    Returns (z_scores_oriented, scores_0_100).
    """
    z_out: List[Optional[float]] = []
    s_out: List[Optional[float]] = []
    for i, v in enumerate(values):
        if v is None or not math.isfinite(v):
            z_out.append(None)
            s_out.append(None)
            continue
        hist = [x for x in values[max(0, i - window + 1):i + 1] if x is not None and math.isfinite(x)]
        if len(hist) < min_obs:
            z_out.append(None)
            s_out.append(None)
            continue
        mu, sd = mean_std(hist)
        if mu is None or sd is None or sd < 1e-9:
            z_out.append(0.0)
            s_out.append(50.0)
            continue
        raw_z = (v - mu) / sd
        z = raw_z if higher_is_easier else -raw_z
        z_clip = max(-3.0, min(3.0, z))
        score = max(0.0, min(100.0, 50.0 + z_clip * (50.0 / 3.0)))
        z_out.append(z_clip)
        s_out.append(score)
    return z_out, s_out


def classify_regime(score: Optional[float]) -> Dict[str, str]:
    if score is None:
        return {"label": "N/A", "level": "neutral", "color": "#94a3b8"}
    if score >= 80:
        return {"label": "ABUNDANT / EASING", "level": "ok", "color": "#10b981"}
    if score >= 60:
        return {"label": "AMPLE / SUPPORTIVE", "level": "cool", "color": "#22d3ee"}
    if score >= 40:
        return {"label": "NEUTRAL / WATCH", "level": "warn", "color": "#f59e0b"}
    if score >= 20:
        return {"label": "TIGHTENING / FRAGILE", "level": "orange", "color": "#fb923c"}
    return {"label": "SCARCE / ACUTE STRESS", "level": "alert", "color": "#f43f5e"}


def classify_indicator(score: Optional[float]) -> Dict[str, str]:
    if score is None:
        return {"label": "N/A", "level": "neutral", "color": "#94a3b8"}
    if score >= 70:
        return {"label": "EASING / AMPLE", "level": "ok", "color": "#10b981"}
    if score >= 52:
        return {"label": "SUPPORTIVE", "level": "cool", "color": "#22d3ee"}
    if score >= 40:
        return {"label": "NEUTRAL", "level": "warn", "color": "#f59e0b"}
    if score >= 25:
        return {"label": "TIGHTENING", "level": "orange", "color": "#fb923c"}
    return {"label": "STRESSED", "level": "alert", "color": "#f43f5e"}


def extract_recession_spans(usrec: List[Tuple[str, float]]) -> List[Dict[str, str]]:
    spans: List[Dict[str, str]] = []
    in_rec = False
    start = ""
    last_d = ""
    for d, v in usrec:
        last_d = d
        if v >= 0.5 and not in_rec:
            in_rec = True
            start = d
        elif v < 0.5 and in_rec:
            in_rec = False
            spans.append({"start": start, "end": d})
    if in_rec and start:
        spans.append({"start": start, "end": last_d})
    return spans


def compute_amihud_series(rows: List[Dict[str, Any]], window: int = 20) -> List[Dict[str, Any]]:
    raw_amihud: List[Optional[float]] = [None]
    raw_dvol: List[Optional[float]] = [None]
    for i in range(1, len(rows)):
        c0 = rows[i - 1]["close"]
        c1 = rows[i]["close"]
        vol = rows[i].get("volume")
        if c0 and c1 and vol and vol > 0 and c0 > 0 and c1 > 0:
            ret = abs(c1 / c0 - 1.0)
            dvol = c1 * vol
            raw_amihud.append((ret / dvol) * 1e11)
            raw_dvol.append(dvol / 1e9)  # $B
        else:
            raw_amihud.append(None)
            raw_dvol.append(None)
    sm_amihud = rolling_mean_list(raw_amihud, window)
    sm_dvol = rolling_mean_list(raw_dvol, window)
    out = []
    for i, r in enumerate(rows):
        out.append({
            "date": r["date"],
            "close": rnum(r["close"], 2),
            "amihud": rnum(sm_amihud[i], 3),
            "dvol_b": rnum(sm_dvol[i], 2),
        })
    return out


# =========================== DATASET BUILDER ===========================

def build_dataset(
    fred: Dict[str, List[Tuple[str, float]]],
    sofr_rows: List[Dict[str, Any]],
    tgcr_rows: List[Dict[str, Any]],
    bgcr_rows: List[Dict[str, Any]],
    effr_rows: List[Dict[str, Any]],
    srf_rows: List[Tuple[str, float]],
    rrp_ops: List[Dict[str, Any]],
    soma_rows: List[Dict[str, Any]],
    pd_pos: List[Tuple[str, float]],
    pd_fails: List[Tuple[str, float]],
    pd_repo: List[Tuple[str, float]],
    tga_daily: List[Tuple[str, float]],
    ofr_fsi: List[Dict[str, Any]],
    ofr_stfm: Dict[str, List[Tuple[str, float]]],
    ecb_m3: List[Tuple[str, float]],
    boj_m2: List[Tuple[str, float]],
    boe_m4: List[Tuple[str, float]],
    boe_res: List[Tuple[str, float]],
    cn_m2: List[Dict[str, Any]],
    yahoo: Dict[str, List[Dict[str, Any]]],
    stables: List[Dict[str, Any]],
    source_status: Dict[str, Dict[str, Any]],
) -> Dict[str, Any]:
    now_utc = dt.datetime.now(dt.timezone.utc)
    now_hkt = now_utc + dt.timedelta(hours=8)

    # Splice IOER (pre Jul 29, 2021) + IORB (Jul 29, 2021+)
    iorb_map: Dict[str, float] = {}
    for d, v in fred.get("IOER", []):
        iorb_map[d] = v
    for d, v in fred.get("IORB", []):
        iorb_map[d] = v
    iorb_spliced = sorted(iorb_map.items(), key=lambda x: x[0])

    # Build causal series with publication lags
    cs_walcl = CausalSeries([(d, v / 1e6) for d, v in fred.get("WALCL", [])], lag_days=1)          # $T
    cs_wresbal = CausalSeries([(d, v / 1e6) for d, v in fred.get("WRESBAL", [])], lag_days=1)      # $T
    cs_wtregen = CausalSeries([(d, v / 1e6) for d, v in fred.get("WTREGEN", [])], lag_days=1)      # $T
    cs_rrp_fred = CausalSeries([(d, v / 1e3) for d, v in fred.get("RRPONTSYD", [])], lag_days=0)   # $T (FRED is $B!)
    cs_tga_dts = CausalSeries([(d, v / 1e3) for d, v in tga_daily], lag_days=1)                    # $T (DTS $B -> $T)
    cs_treast = CausalSeries([(d, v / 1e6) for d, v in fred.get("TREAST", [])], lag_days=1)        # $T
    cs_wshomcb = CausalSeries([(d, v / 1e6) for d, v in fred.get("WSHOMCB", [])], lag_days=1)      # $T
    cs_woral = CausalSeries([(d, v / 1e3) for d, v in fred.get("WORAL", [])], lag_days=1)          # $B
    cs_dw = CausalSeries([(d, v / 1e3) for d, v in fred.get("WLCFLPCL", [])], lag_days=1)          # $B
    cs_swpt = CausalSeries([(d, v / 1e3) for d, v in fred.get("SWPT", [])], lag_days=1)            # $B
    cs_gdp = CausalSeries([(d, v / 1e3) for d, v in fred.get("GDP", [])], lag_days=35)             # $T

    cs_iorb = CausalSeries(iorb_spliced, lag_days=0)
    cs_dcpf3m = CausalSeries(fred.get("DCPF3M", []), lag_days=1)
    cs_dcpn3m = CausalSeries(fred.get("DCPN3M", []), lag_days=1)
    cs_dtb3 = CausalSeries(fred.get("DTB3", []), lag_days=1)
    cs_t10y2y = CausalSeries(fred.get("T10Y2Y", []), lag_days=0)

    cs_m2 = CausalSeries([(d, v / 1e3) for d, v in fred.get("M2SL", [])], lag_days=25)             # $T
    cs_m2v = CausalSeries(fred.get("M2V", []), lag_days=35)
    cs_totbkcr = CausalSeries([(d, v / 1e3) for d, v in fred.get("TOTBKCR", [])], lag_days=9)      # $T
    cs_deps = CausalSeries([(d, v / 1e3) for d, v in fred.get("DPSACBW027SBOG", [])], lag_days=9)  # $T
    cs_busloans = CausalSeries([(d, v / 1e3) for d, v in fred.get("BUSLOANS", [])], lag_days=25)   # $T
    cs_sloos = CausalSeries(fred.get("DRTSCILM", []), lag_days=35)                                 # %
    cs_mmf_tot_fred = CausalSeries([(d, v / 1e6) for d, v in fred.get("MMMFFAQ027S", [])], lag_days=45)  # $T
    cs_wrmfns = CausalSeries([(d, v / 1e3) for d, v in fred.get("WRMFNS", [])], lag_days=8)        # $T

    cs_eurusd = CausalSeries(fred.get("DEXUSEU", []), lag_days=1)
    cs_usdjpy = CausalSeries(fred.get("DEXJPUS", []), lag_days=1)
    cs_usdcny = CausalSeries(fred.get("DEXCHUS", []), lag_days=1)
    cs_gbpusd = CausalSeries(fred.get("DEXUSUK", []), lag_days=1)
    cs_dtwex = CausalSeries(fred.get("DTWEXBGS", []), lag_days=1)

    cs_ecb_eur_t = CausalSeries([(d, v / 1e6) for d, v in fred.get("ECBASSETSW", [])], lag_days=5)  # EUR T
    cs_boj_jpy_t = CausalSeries([(d, v / 1e4) for d, v in fred.get("JPNASSETS", [])], lag_days=15)  # JPY T
    cs_boe_res_gbp_t = CausalSeries([(d, v / 1e6) for d, v in boe_res], lag_days=5)                 # GBP T

    cs_ea_m3_eur_t = CausalSeries([(d, v / 1e6) for d, v in ecb_m3], lag_days=28)                   # EUR T
    cs_jp_m2_jpy_t = CausalSeries([(d, v / 1e4) for d, v in boj_m2], lag_days=25)                   # JPY T
    cs_uk_m4_gbp_t = CausalSeries([(d, v / 1e6) for d, v in boe_m4], lag_days=30)                   # GBP T
    cs_cn_m2_cny_t = CausalSeries([(r["date"], r["m2_100m_cny"] / 1e4) for r in cn_m2], lag_days=15)  # CNY T
    cs_cn_m2_yoy = CausalSeries([(r["date"], r["m2_yoy"]) for r in cn_m2 if r.get("m2_yoy") is not None], lag_days=15)
    cs_cn_m1_yoy = CausalSeries([(r["date"], r["m1_yoy"]) for r in cn_m2 if r.get("m1_yoy") is not None], lag_days=15)

    cs_nfci = CausalSeries(fred.get("NFCI", []), lag_days=5)
    cs_anfci = CausalSeries(fred.get("ANFCI", []), lag_days=5)
    cs_nfci_lev = CausalSeries(fred.get("NFCILEVERAGE", []), lag_days=5)
    cs_nfci_cred = CausalSeries(fred.get("NFCICREDIT", []), lag_days=5)
    cs_nfci_risk = CausalSeries(fred.get("NFCIRISK", []), lag_days=5)
    cs_stlfsi = CausalSeries(fred.get("STLFSI4", []), lag_days=5)
    cs_hy_oas = CausalSeries(fred.get("BAMLH0A0HYM2", []), lag_days=1)
    cs_ig_oas = CausalSeries(fred.get("BAMLC0A0CM", []), lag_days=1)
    cs_ccc_oas = CausalSeries(fred.get("BAMLH0A3HYC", []), lag_days=1)

    cs_pd_pos = CausalSeries(pd_pos, lag_days=8)
    cs_pd_fails = CausalSeries(pd_fails, lag_days=8)
    cs_pd_repo = CausalSeries(pd_repo, lag_days=8)
    cs_srf = CausalSeries(srf_rows, lag_days=0)
    cs_rrp_vol = CausalSeries([(r["date"], r["amt_b"] / 1e3) for r in rrp_ops], lag_days=0)
    cs_rrp_award = CausalSeries([(r["date"], r["award_rate"]) for r in rrp_ops if r.get("award_rate") is not None], lag_days=0)

    cs_ofr_fsi = CausalSeries([(r["date"], r["fsi"]) for r in ofr_fsi], lag_days=1)
    cs_ofr_mmf_tot = CausalSeries([(d, v / 1e12) for d, v in ofr_stfm.get("mmf_tot", [])], lag_days=35)
    cs_ofr_mmf_repo = CausalSeries([(d, v / 1e12) for d, v in ofr_stfm.get("mmf_repo_tot", [])], lag_days=35)
    cs_ofr_mmf_rrp = CausalSeries([(d, v / 1e12) for d, v in ofr_stfm.get("mmf_rrp", [])], lag_days=35)
    cs_ofr_mmf_tsy = CausalSeries([(d, v / 1e12) for d, v in ofr_stfm.get("mmf_tsy", [])], lag_days=35)

    cs_move = CausalSeries([(r["date"], r["close"]) for r in yahoo.get("move", [])], lag_days=0)
    cs_vix = CausalSeries([(r["date"], r["close"]) for r in yahoo.get("vix", [])], lag_days=0)
    cs_vix3m = CausalSeries([(r["date"], r["close"]) for r in yahoo.get("vix3m", [])], lag_days=0)
    cs_dxy = CausalSeries([(r["date"], r["close"]) for r in yahoo.get("dxy", [])], lag_days=0)
    cs_spx = CausalSeries([(r["date"], r["close"]) for r in yahoo.get("spx", [])], lag_days=0)
    cs_gld = CausalSeries([(r["date"], r["close"]) for r in yahoo.get("gld", [])], lag_days=0)
    cs_btc = CausalSeries([(r["date"], r["close"]) for r in yahoo.get("btc", [])], lag_days=0)
    cs_stables = CausalSeries([(r["date"], r["usd_b"]) for r in stables if r.get("usd_b") is not None], lag_days=0)

    # Daily SOFR / Funding Plumbing Series
    tgcr_map = {r["date"]: r for r in tgcr_rows}
    bgcr_map = {r["date"]: r for r in bgcr_rows}
    effr_map = {r["date"]: r for r in effr_rows}
    dvp_r_map = dict(ofr_stfm.get("dvp_rate", []))
    gcf_r_map = dict(ofr_stfm.get("gcf_rate", []))
    tri_r_map = dict(ofr_stfm.get("tri_rate", []))
    dvp_v_map = {d: v / 1e12 for d, v in ofr_stfm.get("dvp_vol", [])}  # Dollars -> $T
    gcf_v_map = {d: v / 1e12 for d, v in ofr_stfm.get("gcf_vol", [])}
    tri_v_map = {d: v / 1e12 for d, v in ofr_stfm.get("tri_vol", [])}

    sofr_daily_raw: List[Dict[str, Any]] = []
    sofr_iorb_obs: List[Tuple[str, float]] = []
    sofr_disp_obs: List[Tuple[str, float]] = []
    sofr_tgcr_obs: List[Tuple[str, float]] = []

    for r in sofr_rows:
        d = r["date"]
        sofr = r["rate"]
        iorb = cs_iorb.at(d)
        tgcr = tgcr_map[d]["rate"] if d in tgcr_map else None
        bgcr = bgcr_map[d]["rate"] if d in bgcr_map else None
        effr = effr_map[d]["rate"] if d in effr_map else None
        rrp_r = cs_rrp_award.at(d)
        p99 = r.get("p99")
        p1 = r.get("p1")
        s_iorb = (sofr - iorb) * 100.0 if iorb is not None else None
        s_effr = (sofr - effr) * 100.0 if effr is not None else None
        s_tgcr = (sofr - tgcr) * 100.0 if tgcr is not None else None
        p99_p1 = (p99 - p1) * 100.0 if (p99 is not None and p1 is not None) else None
        p99_iorb = (p99 - iorb) * 100.0 if (p99 is not None and iorb is not None) else None
        if s_iorb is not None:
            sofr_iorb_obs.append((d, s_iorb))
        if p99_p1 is not None:
            sofr_disp_obs.append((d, p99_p1))
        if s_tgcr is not None:
            sofr_tgcr_obs.append((d, s_tgcr))
        dvp_r = dvp_r_map.get(d)
        gcf_r = gcf_r_map.get(d)
        tri_r = tri_r_map.get(d)
        sofr_daily_raw.append({
            "date": d,
            "sofr": rnum(sofr, 2),
            "effr": rnum(effr, 2),
            "tgcr": rnum(tgcr, 2),
            "bgcr": rnum(bgcr, 2),
            "iorb": rnum(iorb, 2),
            "rrp_award": rnum(rrp_r, 2),
            "sofr_iorb": rnum(s_iorb, 1),
            "sofr_effr": rnum(s_effr, 1),
            "sofr_tgcr": rnum(s_tgcr, 1),
            "p99_p1": rnum(p99_p1, 1),
            "p99_iorb": rnum(p99_iorb, 1),
            "vol_t": rnum(r["vol"] / 1e3, 3) if r.get("vol") is not None else None,
            "dvp_iorb": rnum((dvp_r - iorb) * 100.0, 1) if (dvp_r is not None and iorb is not None) else None,
            "gcf_iorb": rnum((gcf_r - iorb) * 100.0, 1) if (gcf_r is not None and iorb is not None) else None,
            "tri_iorb": rnum((tri_r - iorb) * 100.0, 1) if (tri_r is not None and iorb is not None) else None,
            "dvp_vol_t": rnum(dvp_v_map[d], 3) if d in dvp_v_map else None,
            "gcf_vol_t": rnum(gcf_v_map[d], 3) if d in gcf_v_map else None,
            "tri_vol_t": rnum(tri_v_map[d], 3) if d in tri_v_map else None,
        })

    # 5D rolling averages for SOFR spreads (reduces single-day tax noise in composite)
    def _ma5_cs(obs: List[Tuple[str, float]]) -> CausalSeries:
        vals = [v for _, v in obs]
        ma = rolling_mean_list(vals, 5)
        return CausalSeries([(obs[i][0], ma[i]) for i in range(len(obs)) if ma[i] is not None], lag_days=0)

    cs_sofr_iorb_ma5 = _ma5_cs(sofr_iorb_obs)
    cs_sofr_disp_ma5 = _ma5_cs(sofr_disp_obs)
    cs_sofr_tgcr_ma5 = _ma5_cs(sofr_tgcr_obs)

    # Amihud Illiquidity for SPY, TLT, HYG
    ami_spy = compute_amihud_series(yahoo.get("spy", []), 20)
    ami_tlt = compute_amihud_series(yahoo.get("tlt", []), 20)
    ami_hyg = compute_amihud_series(yahoo.get("hyg", []), 20)
    cs_ami_spy = CausalSeries([(r["date"], r["amihud"]) for r in ami_spy if r["amihud"] is not None], lag_days=0)
    cs_ami_tlt = CausalSeries([(r["date"], r["amihud"]) for r in ami_tlt if r["amihud"] is not None], lag_days=0)
    cs_ami_hyg = CausalSeries([(r["date"], r["amihud"]) for r in ami_hyg if r["amihud"] is not None], lag_days=0)

    # Determine latest available spine date (up to latest Friday or today)
    latest_candidates = [
        fred["WALCL"][-1][0] if fred.get("WALCL") else SPINE_START,
        sofr_rows[-1]["date"] if sofr_rows else SPINE_START,
        yahoo["spx"][-1]["date"] if yahoo.get("spx") else SPINE_START,
    ]
    end_iso = max(latest_candidates)
    spine = build_friday_spine(SPINE_START, end_iso)
    # Include the very latest daily anchor if newer than last Friday by >= 1 day
    if spine and end_iso > spine[-1]:
        spine.append(end_iso)

    n = len(spine)

    # Constant-FX baseline exchange rates (2020-01-03)
    fx_ref_eur = cs_eurusd.at(CONST_FX_REF_DATE) or 1.116
    fx_ref_jpy = cs_usdjpy.at(CONST_FX_REF_DATE) or 108.1
    fx_ref_cny = cs_usdcny.at(CONST_FX_REF_DATE) or 6.966
    fx_ref_gbp = cs_gbpusd.at(CONST_FX_REF_DATE) or 1.308

    # Raw arrays along weekly Friday spine
    fed_walcl: List[Optional[float]] = []
    fed_wresbal: List[Optional[float]] = []
    fed_tga: List[Optional[float]] = []
    fed_rrp: List[Optional[float]] = []
    fed_netliq: List[Optional[float]] = []
    fed_drain: List[Optional[float]] = []
    fed_res_gdp: List[Optional[float]] = []
    fed_treast: List[Optional[float]] = []
    fed_wshomcb: List[Optional[float]] = []
    fed_backstop_b: List[Optional[float]] = []
    fed_srf_b: List[Optional[float]] = []
    fed_dw_b: List[Optional[float]] = []
    fed_swpt_b: List[Optional[float]] = []

    repo_sofr_iorb: List[Optional[float]] = []
    repo_sofr_disp: List[Optional[float]] = []
    repo_sofr_tgcr: List[Optional[float]] = []
    repo_cp_tbill: List[Optional[float]] = []
    repo_cp_nf_tbill: List[Optional[float]] = []
    repo_pd_pos: List[Optional[float]] = []
    repo_pd_fails: List[Optional[float]] = []
    repo_pd_repo: List[Optional[float]] = []

    mon_m2: List[Optional[float]] = []
    mon_m2v: List[Optional[float]] = []
    mon_bkcr: List[Optional[float]] = []
    mon_deps: List[Optional[float]] = []
    mon_ci: List[Optional[float]] = []
    mon_sloos: List[Optional[float]] = []
    mon_mmf_tot: List[Optional[float]] = []
    mon_mmf_ret: List[Optional[float]] = []

    gl_fed_usd: List[Optional[float]] = []
    gl_ecb_usd: List[Optional[float]] = []
    gl_boj_usd: List[Optional[float]] = []
    gl_boe_usd: List[Optional[float]] = []
    gl_g3_usd: List[Optional[float]] = []
    gl_g3_cfx: List[Optional[float]] = []
    gl_ecb_cfx: List[Optional[float]] = []
    gl_boj_cfx: List[Optional[float]] = []
    gl_boe_cfx: List[Optional[float]] = []

    gl_us_m2: List[Optional[float]] = []
    gl_ea_m3_usd: List[Optional[float]] = []
    gl_cn_m2_usd: List[Optional[float]] = []
    gl_jp_m2_usd: List[Optional[float]] = []
    gl_uk_m4_usd: List[Optional[float]] = []
    gl_g5_usd: List[Optional[float]] = []
    gl_g5_cfx: List[Optional[float]] = []
    gl_cn_m2_yoy: List[Optional[float]] = []
    gl_cn_m1_yoy: List[Optional[float]] = []
    gl_dtwex: List[Optional[float]] = []
    gl_dxy: List[Optional[float]] = []
    gl_stables: List[Optional[float]] = []

    st_move: List[Optional[float]] = []
    st_vix: List[Optional[float]] = []
    st_vix3m: List[Optional[float]] = []
    st_vix_ratio: List[Optional[float]] = []
    st_ofr_fsi: List[Optional[float]] = []
    st_nfci: List[Optional[float]] = []
    st_anfci: List[Optional[float]] = []
    st_nfci_lev: List[Optional[float]] = []
    st_nfci_cred: List[Optional[float]] = []
    st_nfci_risk: List[Optional[float]] = []
    st_stlfsi: List[Optional[float]] = []
    st_hy_oas: List[Optional[float]] = []
    st_ig_oas: List[Optional[float]] = []
    st_ccc_oas: List[Optional[float]] = []
    st_ami_spy: List[Optional[float]] = []
    st_ami_tlt: List[Optional[float]] = []
    st_ami_hyg: List[Optional[float]] = []

    mk_spx: List[Optional[float]] = []
    mk_gld: List[Optional[float]] = []
    mk_btc: List[Optional[float]] = []

    for d in spine:
        walcl = cs_walcl.at(d)
        wres = cs_wresbal.at(d)
        tga = cs_tga_dts.at(d) if (d >= "2018-01-05" and cs_tga_dts.at(d) is not None) else cs_wtregen.at(d)
        rrp = cs_rrp_fred.at(d) if cs_rrp_fred.at(d) is not None else (cs_rrp_vol.at(d) or 0.0)
        gdp = cs_gdp.at(d)
        netliq = (walcl - (tga or 0.0) - (rrp or 0.0)) if walcl is not None else None
        drain = ((tga or 0.0) + (rrp or 0.0)) if (tga is not None or rrp is not None) else None
        res_gdp = (wres / gdp * 100.0) if (wres is not None and gdp and gdp > 0) else None
        woral_b = cs_woral.at(d) or 0.0
        srf_b = max(woral_b, cs_srf.at(d) or 0.0) if d >= "2021-07-01" else woral_b
        dw_b = cs_dw.at(d) or 0.0
        swpt_b = cs_swpt.at(d) or 0.0

        fed_walcl.append(walcl)
        fed_wresbal.append(wres)
        fed_tga.append(tga)
        fed_rrp.append(rrp)
        fed_netliq.append(netliq)
        fed_drain.append(drain)
        fed_res_gdp.append(res_gdp)
        fed_treast.append(cs_treast.at(d))
        fed_wshomcb.append(cs_wshomcb.at(d))
        fed_srf_b.append(srf_b)
        fed_dw_b.append(dw_b)
        fed_swpt_b.append(swpt_b)
        fed_backstop_b.append(srf_b + dw_b + swpt_b)

        # Pillar 2
        cp_f = cs_dcpf3m.at(d)
        cp_nf = cs_dcpn3m.at(d)
        tb3 = cs_dtb3.at(d)
        repo_sofr_iorb.append(cs_sofr_iorb_ma5.at(d))
        repo_sofr_disp.append(cs_sofr_disp_ma5.at(d))
        repo_sofr_tgcr.append(cs_sofr_tgcr_ma5.at(d))
        repo_cp_tbill.append((cp_f - tb3) * 100.0 if (cp_f is not None and tb3 is not None) else None)
        repo_cp_nf_tbill.append((cp_nf - tb3) * 100.0 if (cp_nf is not None and tb3 is not None) else None)
        repo_pd_pos.append(cs_pd_pos.at(d))
        repo_pd_fails.append(cs_pd_fails.at(d))
        repo_pd_repo.append(cs_pd_repo.at(d))

        # Pillar 3
        mon_m2.append(cs_m2.at(d))
        mon_m2v.append(cs_m2v.at(d))
        mon_bkcr.append(cs_totbkcr.at(d))
        mon_deps.append(cs_deps.at(d))
        mon_ci.append(cs_busloans.at(d))
        mon_sloos.append(cs_sloos.at(d))
        mmf_ofr = cs_ofr_mmf_tot.at(d)
        mon_mmf_tot.append(mmf_ofr if mmf_ofr is not None else cs_mmf_tot_fred.at(d))
        mon_mmf_ret.append(cs_wrmfns.at(d))

        # Pillar 4 (Global CB & G5 Broad Money)
        eu = cs_eurusd.at(d)
        jp = cs_usdjpy.at(d)
        cn = cs_usdcny.at(d)
        uk = cs_gbpusd.at(d)

        ecb_e = cs_ecb_eur_t.at(d)
        boj_j = cs_boj_jpy_t.at(d)
        boe_g = cs_boe_res_gbp_t.at(d)
        ecb_u = (ecb_e * eu) if (ecb_e is not None and eu is not None) else None
        boj_u = (boj_j / jp) if (boj_j is not None and jp is not None and jp > 0) else None
        boe_u = (boe_g * uk) if (boe_g is not None and uk is not None) else None
        ecb_c = (ecb_e * fx_ref_eur) if ecb_e is not None else None
        boj_c = (boj_j / fx_ref_jpy) if boj_j is not None else None
        boe_c = (boe_g * fx_ref_gbp) if boe_g is not None else None

        g3_u = (walcl + ecb_u + boj_u) if (walcl is not None and ecb_u is not None and boj_u is not None) else None
        g3_c = (walcl + ecb_c + boj_c) if (walcl is not None and ecb_c is not None and boj_c is not None) else None

        gl_fed_usd.append(walcl)
        gl_ecb_usd.append(ecb_u)
        gl_boj_usd.append(boj_u)
        gl_boe_usd.append(boe_u)
        gl_g3_usd.append(g3_u)
        gl_g3_cfx.append(g3_c)
        gl_ecb_cfx.append(ecb_c)
        gl_boj_cfx.append(boj_c)
        gl_boe_cfx.append(boe_c)

        us_m2 = cs_m2.at(d)
        ea_m3_e = cs_ea_m3_eur_t.at(d)
        cn_m2_c = cs_cn_m2_cny_t.at(d)
        jp_m2_j = cs_jp_m2_jpy_t.at(d)
        uk_m4_g = cs_uk_m4_gbp_t.at(d)

        ea_m3_u = (ea_m3_e * eu) if (ea_m3_e is not None and eu is not None) else None
        cn_m2_u = (cn_m2_c / cn) if (cn_m2_c is not None and cn is not None and cn > 0) else None
        jp_m2_u = (jp_m2_j / jp) if (jp_m2_j is not None and jp is not None and jp > 0) else None
        uk_m4_u = (uk_m4_g * uk) if (uk_m4_g is not None and uk is not None) else None

        g5_u = (
            us_m2 + ea_m3_u + cn_m2_u + jp_m2_u + uk_m4_u
            if all(x is not None for x in (us_m2, ea_m3_u, cn_m2_u, jp_m2_u, uk_m4_u))
            else None
        )
        g5_c = (
            us_m2 + (ea_m3_e * fx_ref_eur) + (cn_m2_c / fx_ref_cny) + (jp_m2_j / fx_ref_jpy) + (uk_m4_g * fx_ref_gbp)
            if all(x is not None for x in (us_m2, ea_m3_e, cn_m2_c, jp_m2_j, uk_m4_g))
            else None
        )

        gl_us_m2.append(us_m2)
        gl_ea_m3_usd.append(ea_m3_u)
        gl_cn_m2_usd.append(cn_m2_u)
        gl_jp_m2_usd.append(jp_m2_u)
        gl_uk_m4_usd.append(uk_m4_u)
        gl_g5_usd.append(g5_u)
        gl_g5_cfx.append(g5_c)
        gl_cn_m2_yoy.append(cs_cn_m2_yoy.at(d))
        gl_cn_m1_yoy.append(cs_cn_m1_yoy.at(d))
        gl_dtwex.append(cs_dtwex.at(d))
        gl_dxy.append(cs_dxy.at(d))
        gl_stables.append(cs_stables.at(d))

        # Pillar 5
        mv = cs_move.at(d)
        vx = cs_vix.at(d)
        vx3 = cs_vix3m.at(d)
        st_move.append(mv)
        st_vix.append(vx)
        st_vix3m.append(vx3)
        st_vix_ratio.append(vx / vx3 if (vx is not None and vx3 and vx3 > 0) else None)
        st_ofr_fsi.append(cs_ofr_fsi.at(d))
        st_nfci.append(cs_nfci.at(d))
        st_anfci.append(cs_anfci.at(d))
        st_nfci_lev.append(cs_nfci_lev.at(d))
        st_nfci_cred.append(cs_nfci_cred.at(d))
        st_nfci_risk.append(cs_nfci_risk.at(d))
        st_stlfsi.append(cs_stlfsi.at(d))
        st_hy_oas.append(cs_hy_oas.at(d))
        st_ig_oas.append(cs_ig_oas.at(d))
        st_ccc_oas.append(cs_ccc_oas.at(d))
        st_ami_spy.append(cs_ami_spy.at(d))
        st_ami_tlt.append(cs_ami_tlt.at(d))
        st_ami_hyg.append(cs_ami_hyg.at(d))

        mk_spx.append(cs_spx.at(d))
        mk_gld.append(cs_gld.at(d))
        mk_btc.append(cs_btc.at(d))

    # Derived growth rates along weekly spine
    def _chg_arr(arr: List[Optional[float]], lag_w: int) -> List[Optional[float]]:
        return [pct_chg(arr[i], arr[i - lag_w]) if i >= lag_w else None for i in range(n)]

    def _ann_chg_arr(arr: List[Optional[float]], lag_w: int) -> List[Optional[float]]:
        out: List[Optional[float]] = []
        for i in range(n):
            if i < lag_w or arr[i] is None or arr[i - lag_w] is None or arr[i - lag_w] <= 0:
                out.append(None)
            else:
                out.append(((arr[i] / arr[i - lag_w]) ** (52.0 / lag_w) - 1.0) * 100.0)
        return out

    def _diff_arr(arr: List[Optional[float]], lag_w: int) -> List[Optional[float]]:
        return [(arr[i] - arr[i - lag_w]) if (i >= lag_w and arr[i] is not None and arr[i - lag_w] is not None) else None for i in range(n)]

    fed_nl_13w = _chg_arr(fed_netliq, 13)
    fed_nl_yoy = _chg_arr(fed_netliq, 52)
    fed_nl_4w_b = [(d * 1000.0 if d is not None else None) for d in _diff_arr(fed_netliq, 4)]
    fed_nl_13w_b = [(d * 1000.0 if d is not None else None) for d in _diff_arr(fed_netliq, 13)]
    fed_drain_13w_b = [(d * 1000.0 if d is not None else None) for d in _diff_arr(fed_drain, 13)]
    fed_qt_pace_b = [
        ((fed_walcl[i] - fed_walcl[i - 13]) * 1000.0 / 3.0)
        if (i >= 13 and fed_walcl[i] is not None and fed_walcl[i - 13] is not None)
        else None
        for i in range(n)
    ]

    mon_m2_yoy = _chg_arr(mon_m2, 52)
    mon_m2_3m_ann = _ann_chg_arr(mon_m2, 13)
    mon_bkcr_yoy = _chg_arr(mon_bkcr, 52)
    mon_deps_yoy = _chg_arr(mon_deps, 52)
    mon_ci_yoy = _chg_arr(mon_ci, 52)

    gl_g3_yoy = _chg_arr(gl_g3_usd, 52)
    gl_g3_cfx_yoy = _chg_arr(gl_g3_cfx, 52)
    gl_g5_yoy = _chg_arr(gl_g5_usd, 52)
    gl_g5_3m_ann = _ann_chg_arr(gl_g5_usd, 13)
    gl_g5_cfx_yoy = _chg_arr(gl_g5_cfx, 52)
    gl_dtwex_26w = _chg_arr(gl_dtwex, 26)
    gl_stables_yoy = _chg_arr(gl_stables, 52)

    # Regional pp contributions to Global G5 M2 YoY (USD)
    gl_contrib_us: List[Optional[float]] = []
    gl_contrib_cn: List[Optional[float]] = []
    gl_contrib_ea: List[Optional[float]] = []
    gl_contrib_jp: List[Optional[float]] = []
    gl_contrib_uk: List[Optional[float]] = []
    for i in range(n):
        if i < 52 or gl_g5_usd[i - 52] in (None, 0):
            gl_contrib_us.append(None)
            gl_contrib_cn.append(None)
            gl_contrib_ea.append(None)
            gl_contrib_jp.append(None)
            gl_contrib_uk.append(None)
            continue
        base = gl_g5_usd[i - 52]
        gl_contrib_us.append(((gl_us_m2[i] - gl_us_m2[i - 52]) / base * 100.0) if (gl_us_m2[i] is not None and gl_us_m2[i - 52] is not None) else None)
        gl_contrib_cn.append(((gl_cn_m2_usd[i] - gl_cn_m2_usd[i - 52]) / base * 100.0) if (gl_cn_m2_usd[i] is not None and gl_cn_m2_usd[i - 52] is not None) else None)
        gl_contrib_ea.append(((gl_ea_m3_usd[i] - gl_ea_m3_usd[i - 52]) / base * 100.0) if (gl_ea_m3_usd[i] is not None and gl_ea_m3_usd[i - 52] is not None) else None)
        gl_contrib_jp.append(((gl_jp_m2_usd[i] - gl_jp_m2_usd[i - 52]) / base * 100.0) if (gl_jp_m2_usd[i] is not None and gl_jp_m2_usd[i - 52] is not None) else None)
        gl_contrib_uk.append(((gl_uk_m4_usd[i] - gl_uk_m4_usd[i - 52]) / base * 100.0) if (gl_uk_m4_usd[i] is not None and gl_uk_m4_usd[i - 52] is not None) else None)

    # Composite Amihud Z-score (strictly causal)
    z_ami_spy, _ = causal_score_series(st_ami_spy, higher_is_easier=False, window=260, min_obs=52)
    z_ami_tlt, _ = causal_score_series(st_ami_tlt, higher_is_easier=False, window=260, min_obs=52)
    z_ami_hyg, _ = causal_score_series(st_ami_hyg, higher_is_easier=False, window=260, min_obs=52)
    st_ami_comp_z: List[Optional[float]] = []
    for i in range(n):
        vals = [x for x in (z_ami_spy[i], z_ami_tlt[i], z_ami_hyg[i]) if x is not None]
        st_ami_comp_z.append(sum(vals) / len(vals) if vals else None)
    st_ami_score = [max(0.0, min(100.0, 50.0 + z * (50.0 / 3.0))) if z is not None else None for z in st_ami_comp_z]

    # Causal 0-100 liquidity scores for all 20 indicators (trailing 5Y / 260W window)
    z_fed_nl_13w, s_fed_nl_13w = causal_score_series(fed_nl_13w, True, 260, 78)
    z_fed_nl_yoy, s_fed_nl_yoy = causal_score_series(fed_nl_yoy, True, 260, 78)
    z_fed_res_gdp, s_fed_res_gdp = causal_score_series(fed_res_gdp, True, 260, 78)
    z_fed_backstop, s_fed_backstop = causal_score_series(fed_backstop_b, False, 260, 78)
    z_fed_drain, s_fed_drain = causal_score_series(fed_drain_13w_b, False, 260, 78)

    z_repo_si, s_repo_si = causal_score_series(repo_sofr_iorb, False, 260, 52)
    z_repo_disp, s_repo_disp = causal_score_series(repo_sofr_disp, False, 260, 52)
    z_repo_st, s_repo_st = causal_score_series(repo_sofr_tgcr, False, 260, 52)
    z_repo_cp, s_repo_cp = causal_score_series(repo_cp_tbill, False, 260, 78)
    z_repo_fails, s_repo_fails = causal_score_series(repo_pd_fails, False, 260, 52)

    z_mon_m2, s_mon_m2 = causal_score_series(mon_m2_yoy, True, 260, 78)
    z_mon_bkcr, s_mon_bkcr = causal_score_series(mon_bkcr_yoy, True, 260, 78)
    z_mon_ci, s_mon_ci = causal_score_series(mon_ci_yoy, True, 260, 78)
    z_mon_sloos, s_mon_sloos = causal_score_series(mon_sloos, False, 260, 78)

    z_gl_g3, s_gl_g3 = causal_score_series(gl_g3_yoy, True, 260, 78)
    z_gl_g5, s_gl_g5 = causal_score_series(gl_g5_yoy, True, 260, 78)
    z_gl_usd, s_gl_usd = causal_score_series(gl_dtwex_26w, False, 260, 78)

    z_st_move, s_st_move = causal_score_series(st_move, False, 260, 78)
    z_st_ofr, s_st_ofr = causal_score_series(st_ofr_fsi, False, 260, 78)
    z_st_nfci, s_st_nfci = causal_score_series(st_nfci, False, 260, 78)
    z_st_stl, s_st_stl = causal_score_series(st_stlfsi, False, 260, 78)
    z_st_hy, s_st_hy = causal_score_series(st_hy_oas, False, 260, 78)

    def _avg(vals: List[Optional[float]]) -> Optional[float]:
        valid = [v for v in vals if v is not None and math.isfinite(v)]
        return sum(valid) / len(valid) if valid else None

    p_fed: List[Optional[float]] = []
    p_repo: List[Optional[float]] = []
    p_money: List[Optional[float]] = []
    p_global: List[Optional[float]] = []
    p_stress: List[Optional[float]] = []
    overall: List[Optional[float]] = []

    for i in range(n):
        pf = _avg([s_fed_nl_13w[i], s_fed_nl_yoy[i], s_fed_res_gdp[i], s_fed_backstop[i], s_fed_drain[i]])
        pr = _avg([s_repo_si[i], s_repo_disp[i], s_repo_st[i], s_repo_cp[i], s_repo_fails[i]])
        pm = _avg([s_mon_m2[i], s_mon_bkcr[i], s_mon_ci[i], s_mon_sloos[i]])
        pg = _avg([s_gl_g3[i], s_gl_g5[i], s_gl_usd[i]])
        ps = _avg([s_st_move[i], s_st_ofr[i], _avg([s_st_nfci[i], s_st_stl[i]]), s_st_hy[i], st_ami_score[i]])
        p_fed.append(pf)
        p_repo.append(pr)
        p_money.append(pm)
        p_global.append(pg)
        p_stress.append(ps)
        wt_num = 0.0
        wt_den = 0.0
        for val, key in ((pf, "fed"), (pr, "repo"), (pm, "money"), (pg, "global"), (ps, "stress")):
            if val is not None:
                w = PILLAR_WEIGHTS[key]
                wt_num += val * w
                wt_den += w
        overall.append(wt_num / wt_den if wt_den >= 0.45 else None)

    # Trim composite timeline to rows where overall is defined (starts ~2009-2010)
    composite_rows: List[Dict[str, Any]] = []
    overlay_rows: List[Dict[str, Any]] = []
    fed_rows: List[Dict[str, Any]] = []
    money_rows: List[Dict[str, Any]] = []
    global_rows: List[Dict[str, Any]] = []
    stress_rows: List[Dict[str, Any]] = []
    repo_weekly_rows: List[Dict[str, Any]] = []

    for i, d in enumerate(spine):
        if overall[i] is not None:
            composite_rows.append({
                "date": d,
                "overall": rnum(overall[i], 1),
                "fed": rnum(p_fed[i], 1),
                "repo": rnum(p_repo[i], 1),
                "money": rnum(p_money[i], 1),
                "global": rnum(p_global[i], 1),
                "stress": rnum(p_stress[i], 1),
            })
        overlay_rows.append({
            "date": d,
            "composite": rnum(overall[i], 1),
            "fed_nl": rnum(fed_netliq[i], 3),
            "g5_m2": rnum(gl_g5_usd[i], 2),
            "g5_m2_yoy": rnum(gl_g5_yoy[i], 2),
            "spx": rnum(mk_spx[i], 1),
            "gld": rnum(mk_gld[i], 2),
            "btc": rnum(mk_btc[i], 1),
        })
        fed_rows.append({
            "date": d,
            "walcl": rnum(fed_walcl[i], 3),
            "wresbal": rnum(fed_wresbal[i], 3),
            "tga": rnum(fed_tga[i], 3),
            "rrp": rnum(fed_rrp[i], 3),
            "netliq": rnum(fed_netliq[i], 3),
            "nl_13w_pct": rnum(fed_nl_13w[i], 2),
            "nl_yoy_pct": rnum(fed_nl_yoy[i], 2),
            "res_gdp": rnum(fed_res_gdp[i], 2),
            "treast": rnum(fed_treast[i], 3),
            "mbs": rnum(fed_wshomcb[i], 3),
            "qt_pace_b": rnum(fed_qt_pace_b[i], 1),
            "srf_b": rnum(fed_srf_b[i], 2),
            "dw_b": rnum(fed_dw_b[i], 2),
            "swpt_b": rnum(fed_swpt_b[i], 2),
            "backstop_b": rnum(fed_backstop_b[i], 2),
        })
        repo_weekly_rows.append({
            "date": d,
            "sofr_iorb": rnum(repo_sofr_iorb[i], 1),
            "sofr_disp": rnum(repo_sofr_disp[i], 1),
            "sofr_tgcr": rnum(repo_sofr_tgcr[i], 1),
            "cp_fin_tbill": rnum(repo_cp_tbill[i], 1),
            "cp_nf_tbill": rnum(repo_cp_nf_tbill[i], 1),
            "pd_pos_b": rnum(repo_pd_pos[i], 1),
            "pd_fails_b": rnum(repo_pd_fails[i], 1),
            "pd_repo_b": rnum(repo_pd_repo[i], 1),
        })
        money_rows.append({
            "date": d,
            "m2_t": rnum(mon_m2[i], 3),
            "m2_yoy": rnum(mon_m2_yoy[i], 2),
            "m2_3m_ann": rnum(mon_m2_3m_ann[i], 2),
            "m2v": rnum(mon_m2v[i], 3),
            "bkcr_t": rnum(mon_bkcr[i], 3),
            "bkcr_yoy": rnum(mon_bkcr_yoy[i], 2),
            "deps_t": rnum(mon_deps[i], 3),
            "deps_yoy": rnum(mon_deps_yoy[i], 2),
            "ci_t": rnum(mon_ci[i], 3),
            "ci_yoy": rnum(mon_ci_yoy[i], 2),
            "sloos": rnum(mon_sloos[i], 1),
            "sloos_inv": rnum(-mon_sloos[i], 1) if mon_sloos[i] is not None else None,
            "mmf_tot_t": rnum(mon_mmf_tot[i], 3),
            "mmf_ret_t": rnum(mon_mmf_ret[i], 3),
            "mmf_repo_t": rnum(cs_ofr_mmf_repo.at(d), 3),
            "mmf_rrp_t": rnum(cs_ofr_mmf_rrp.at(d), 3),
            "mmf_tsy_t": rnum(cs_ofr_mmf_tsy.at(d), 3),
        })
        global_rows.append({
            "date": d,
            "fed_usd": rnum(gl_fed_usd[i], 3),
            "ecb_usd": rnum(gl_ecb_usd[i], 3),
            "boj_usd": rnum(gl_boj_usd[i], 3),
            "boe_usd": rnum(gl_boe_usd[i], 3),
            "g3_usd": rnum(gl_g3_usd[i], 3),
            "g3_yoy": rnum(gl_g3_yoy[i], 2),
            "g3_cfx": rnum(gl_g3_cfx[i], 3),
            "g3_cfx_yoy": rnum(gl_g3_cfx_yoy[i], 2),
            "ecb_cfx": rnum(gl_ecb_cfx[i], 3),
            "boj_cfx": rnum(gl_boj_cfx[i], 3),
            "boe_cfx": rnum(gl_boe_cfx[i], 3),
            "us_m2": rnum(gl_us_m2[i], 2),
            "ea_m3_usd": rnum(gl_ea_m3_usd[i], 2),
            "cn_m2_usd": rnum(gl_cn_m2_usd[i], 2),
            "jp_m2_usd": rnum(gl_jp_m2_usd[i], 2),
            "uk_m4_usd": rnum(gl_uk_m4_usd[i], 2),
            "g5_usd": rnum(gl_g5_usd[i], 2),
            "g5_yoy": rnum(gl_g5_yoy[i], 2),
            "g5_3m_ann": rnum(gl_g5_3m_ann[i], 2),
            "g5_cfx": rnum(gl_g5_cfx[i], 2),
            "g5_cfx_yoy": rnum(gl_g5_cfx_yoy[i], 2),
            "cn_m2_yoy": rnum(gl_cn_m2_yoy[i], 2),
            "cn_m1_yoy": rnum(gl_cn_m1_yoy[i], 2),
            "contrib_us": rnum(gl_contrib_us[i], 2),
            "contrib_cn": rnum(gl_contrib_cn[i], 2),
            "contrib_ea": rnum(gl_contrib_ea[i], 2),
            "contrib_jp": rnum(gl_contrib_jp[i], 2),
            "contrib_uk": rnum(gl_contrib_uk[i], 2),
            "dtwex": rnum(gl_dtwex[i], 2),
            "dtwex_26w": rnum(gl_dtwex_26w[i], 2),
            "dxy": rnum(gl_dxy[i], 2),
            "stables_b": rnum(gl_stables[i], 2),
            "stables_yoy": rnum(gl_stables_yoy[i], 1),
        })
        stress_rows.append({
            "date": d,
            "move": rnum(st_move[i], 1),
            "vix": rnum(st_vix[i], 1),
            "vix3m": rnum(st_vix3m[i], 1),
            "vix_ratio": rnum(st_vix_ratio[i], 3),
            "ofr_fsi": rnum(st_ofr_fsi[i], 3),
            "nfci": rnum(st_nfci[i], 3),
            "anfci": rnum(st_anfci[i], 3),
            "nfci_lev": rnum(st_nfci_lev[i], 3),
            "nfci_cred": rnum(st_nfci_cred[i], 3),
            "nfci_risk": rnum(st_nfci_risk[i], 3),
            "stlfsi": rnum(st_stlfsi[i], 3),
            "hy_oas": rnum(st_hy_oas[i], 2),
            "ig_oas": rnum(st_ig_oas[i], 2),
            "ccc_oas": rnum(st_ccc_oas[i], 2),
            "ami_spy": rnum(st_ami_spy[i], 3),
            "ami_tlt": rnum(st_ami_tlt[i], 3),
            "ami_hyg": rnum(st_ami_hyg[i], 3),
            "ami_comp_z": rnum(st_ami_comp_z[i], 2),
        })

    # Latest Composite summary & 4W / 13W impulse
    last_idx = n - 1
    ov_now = overall[last_idx]
    ov_4w = overall[last_idx - 4] if last_idx >= 4 else None
    ov_13w = overall[last_idx - 13] if last_idx >= 13 else None
    imp_4w = (ov_now - ov_4w) if (ov_now is not None and ov_4w is not None) else None
    imp_13w = (ov_now - ov_13w) if (ov_now is not None and ov_13w is not None) else None
    if imp_13w is None:
        imp_label = "N/A"
    elif imp_13w >= 4.0:
        imp_label = "Expanding"
    elif imp_13w <= -4.0:
        imp_label = "Draining"
    else:
        imp_label = "Stable"

    # Helper to extract latest non-null with 1M (4w) and 3M (13w) deltas
    def _last_val(arr: List[Optional[float]]) -> Tuple[Optional[int], Optional[float]]:
        for j in range(len(arr) - 1, -1, -1):
            if arr[j] is not None and math.isfinite(arr[j]):
                return j, arr[j]
        return None, None

    def _sc_item(
        sc_id: str,
        pillar_key: str,
        pillar_label: str,
        label: str,
        source: str,
        val_arr: List[Optional[float]],
        z_arr: List[Optional[float]],
        s_arr: List[Optional[float]],
        fmt_fn: Any,
        unit_delta: str,
        detail: str,
        date_override: Optional[str] = None,
    ) -> Dict[str, Any]:
        idx, val = _last_val(val_arr)
        d1m = None
        d3m = None
        if idx is not None:
            if idx >= 4 and val_arr[idx - 4] is not None:
                d1m = val - val_arr[idx - 4]
            if idx >= 13 and val_arr[idx - 13] is not None:
                d3m = val - val_arr[idx - 13]
        z_idx, z_val = _last_val(z_arr)
        s_idx, s_val = _last_val(s_arr)
        obs_date = date_override or (spine[idx] if idx is not None else "—")
        fmt_delta = lambda dv: (f"{dv:+.2f}{unit_delta}" if abs(dv) < 100 else f"{dv:+.1f}{unit_delta}") if dv is not None else "—"
        if unit_delta == " bps":
            fmt_delta = lambda dv: f"{dv:+.1f} bps" if dv is not None else "—"
        elif unit_delta == " pp":
            fmt_delta = lambda dv: f"{dv:+.2f} pp" if dv is not None else "—"
        elif unit_delta == "B":
            fmt_delta = lambda dv: f"{dv:+.1f}B" if dv is not None else "—"
        return {
            "id": sc_id,
            "pillar_key": pillar_key,
            "pillar": pillar_label,
            "label": label,
            "source": source,
            "date": obs_date,
            "raw_val": rnum(val, 4),
            "display_val": fmt_fn(val) if val is not None else "—",
            "delta_1m": fmt_delta(d1m),
            "delta_3m": fmt_delta(d3m),
            "z_score": rnum(z_val, 2),
            "score": rnum(s_val, 1),
            "signal": classify_indicator(s_val),
            "detail": detail,
        }

    latest_walcl_d = fred["WALCL"][-1][0] if fred.get("WALCL") else None
    latest_sofr_d = sofr_rows[-1]["date"] if sofr_rows else None
    latest_tga_d = tga_daily[-1][0] if tga_daily else None
    latest_ofr_d = ofr_fsi[-1]["date"] if ofr_fsi else None
    latest_m2_d = fred["M2SL"][-1][0] if fred.get("M2SL") else None
    latest_move_d = yahoo["move"][-1]["date"] if yahoo.get("move") else None
    latest_pd_d = pd_fails[-1][0] if pd_fails else None

    scorecard: List[Dict[str, Any]] = [
        # Pillar 1: Fed Balance Sheet & Reserves (5)
        _sc_item("fed_nl_13w", "fed", "Fed Balance Sheet", "Fed Net Liquidity (13W %)", "FRED + DTS", fed_nl_13w, z_fed_nl_13w, s_fed_nl_13w, lambda v: f"{v:+.2f}%", " pp", "WALCL − TGA − ON RRP 13-week momentum", latest_tga_d or latest_walcl_d),
        _sc_item("fed_nl_yoy", "fed", "Fed Balance Sheet", "Fed Net Liquidity (YoY %)", "FRED + DTS", fed_nl_yoy, z_fed_nl_yoy, s_fed_nl_yoy, lambda v: f"{v:+.2f}%", " pp", "Annual change in Fed high-powered liquidity", latest_tga_d or latest_walcl_d),
        _sc_item("fed_res_gdp", "fed", "Fed Balance Sheet", "Bank Reserves (% Nominal GDP)", "FRED H.4.1 / GDP", fed_res_gdp, z_fed_res_gdp, s_fed_res_gdp, lambda v: f"{v:.2f}%", " pp", "Ample ≥10%, Watch 9–10%, Scarce <8%", latest_walcl_d),
        _sc_item("fed_backstop", "fed", "Fed Balance Sheet", "Fed Backstops (SRF + DW + Swaps)", "NY Fed / H.4.1", fed_backstop_b, z_fed_backstop, s_fed_backstop, lambda v: f"${v:.1f}B", "B", "Emergency liquidity demand (inverted)", latest_walcl_d),
        _sc_item("fed_drain", "fed", "Fed Balance Sheet", "TGA + ON RRP 13W Drain", "DTS + NY Fed", fed_drain_13w_b, z_fed_drain, s_fed_drain, lambda v: f"${v:+.1f}B", "B", "Cash absorbed by Treasury & RRP (inverted)", latest_tga_d),
        # Pillar 2: Repo & Funding Plumbing (5)
        _sc_item("repo_si", "repo", "Repo & Plumbing", "SOFR − IORB Spread (5D MA)", "NY Fed / FRED", repo_sofr_iorb, z_repo_si, s_repo_si, lambda v: f"{v:+.1f} bps", " bps", "Secured funding pressure vs. reserve rate (inv.)", latest_sofr_d),
        _sc_item("repo_disp", "repo", "Repo & Plumbing", "SOFR 99th − 1st Pct (5D MA)", "NY Fed", repo_sofr_disp, z_repo_disp, s_repo_disp, lambda v: f"{v:.1f} bps", " bps", "Intraday repo tail stress & dispersion (inv.)", latest_sofr_d),
        _sc_item("repo_st", "repo", "Repo & Plumbing", "SOFR − TGCR Spread (5D MA)", "NY Fed", repo_sofr_tgcr, z_repo_st, s_repo_st, lambda v: f"{v:+.1f} bps", " bps", "Cleared vs. tri-party dealer bottleneck (inv.)", latest_sofr_d),
        _sc_item("repo_cp", "repo", "Repo & Plumbing", "3M Fin CP − 3M T-Bill", "FRED", repo_cp_tbill, z_repo_cp, s_repo_cp, lambda v: f"{v:+.1f} bps", " bps", "Short-term bank funding stress proxy (inv.)", fred["DCPF3M"][-1][0] if fred.get("DCPF3M") else None),
        _sc_item("repo_fails", "repo", "Repo & Plumbing", "PD Treasury Fails-to-Deliver", "NY Fed PD", repo_pd_fails, z_repo_fails, s_repo_fails, lambda v: f"${v:.1f}B", "B", "Settlement bottlenecks in UST collateral (inv.)", latest_pd_d),
        # Pillar 3: Broad Money & Bank Credit (4)
        _sc_item("mon_m2", "money", "Money & Credit", "US M2 Money Supply (YoY %)", "FRED M2SL", mon_m2_yoy, z_mon_m2, s_mon_m2, lambda v: f"{v:+.2f}%", " pp", "Broad domestic money stock growth", latest_m2_d),
        _sc_item("mon_bkcr", "money", "Money & Credit", "Commercial Bank Credit (YoY %)", "FRED H.8", mon_bkcr_yoy, z_mon_bkcr, s_mon_bkcr, lambda v: f"{v:+.2f}%", " pp", "Total bank loans + securities expansion", fred["TOTBKCR"][-1][0] if fred.get("TOTBKCR") else None),
        _sc_item("mon_ci", "money", "Money & Credit", "C&I Loan Growth (YoY %)", "FRED BUSLOANS", mon_ci_yoy, z_mon_ci, s_mon_ci, lambda v: f"{v:+.2f}%", " pp", "Private corporate credit creation", fred["BUSLOANS"][-1][0] if fred.get("BUSLOANS") else None),
        _sc_item("mon_sloos", "money", "Money & Credit", "Fed SLOOS Tightening (C&I)", "FRED DRTSCILM", mon_sloos, z_mon_sloos, s_mon_sloos, lambda v: f"{v:+.1f}%", " pp", "Net % banks tightening lending standards (inv.)", fred["DRTSCILM"][-1][0] if fred.get("DRTSCILM") else None),
        # Pillar 4: Global Liquidity (3)
        _sc_item("gl_g3", "global", "Global Liquidity", "G3 CB Assets YoY (USD)", "Fed/ECB/BoJ", gl_g3_yoy, z_gl_g3, s_gl_g3, lambda v: f"{v:+.2f}%", " pp", "Fed + ECB + BoJ combined USD balance sheet", fred["ECBASSETSW"][-1][0] if fred.get("ECBASSETSW") else None),
        _sc_item("gl_g5", "global", "Global Liquidity", "Global G5 M2/M3 YoY (USD)", "US/CN/EA/JP/UK", gl_g5_yoy, z_gl_g5, s_gl_g5, lambda v: f"{v:+.2f}%", " pp", "USD-translated broad money supply impulse", cn_m2[-1]["date"] if cn_m2 else latest_m2_d),
        _sc_item("gl_usd", "global", "Global Liquidity", "Broad USD 6M Change", "FRED DTWEXBGS", gl_dtwex_26w, z_gl_usd, s_gl_usd, lambda v: f"{v:+.2f}%", " pp", "Stronger USD tightens offshore funding (inv.)", fred["DTWEXBGS"][-1][0] if fred.get("DTWEXBGS") else None),
        # Pillar 5: Collateral, Stress & Market Depth (3? -> actually 4 -> make total 20!)
        # Actually we have 5 + 5 + 4 + 3 = 17 so far -> add MOVE, OFR FSI, NFCI/HY/Amihud = 5 -> 22? Let's keep 20 clean!
        # Let's include MOVE, OFR FSI, HY OAS — OR keep all 21 and label accurately as Unified 21-Indicator or combine NFCI/STLFSI into 1 -> 21, or show exact count dynamically!
        # Plan said 20-indicator scorecard; let's check: 4 Fed + 4 Repo + 4 Money + 3 Global + 5 Stress? No, let's check our list:
        _sc_item("st_move", "stress", "Stress & Depth", "MOVE Treasury Volatility", "Yahoo ^MOVE", st_move, z_st_move, s_st_move, lambda v: f"{v:.1f}", "", "Collateral haircut & dealer VaR driver (inv.)", latest_move_d),
        _sc_item("st_ofr", "stress", "Stress & Depth", "OFR Financial Stress Index", "OFR FSI", st_ofr_fsi, z_st_ofr, s_st_ofr, lambda v: f"{v:+.2f}", "", "33-variable global systemic stress gauge (inv.)", latest_ofr_d),
        _sc_item("st_nfci", "stress", "Stress & Depth", "Chicago Fed NFCI", "FRED NFCI", st_nfci, z_st_nfci, s_st_nfci, lambda v: f"{v:+.3f}", "", "105-variable US financial conditions (inv.)", fred["NFCI"][-1][0] if fred.get("NFCI") else None),
        _sc_item("st_hy", "stress", "Stress & Depth", "US High Yield OAS", "FRED HY OAS", st_hy_oas, z_st_hy, s_st_hy, lambda v: f"{v:.2f}%", " pp", "Corporate credit liquidity spread (inv.)", fred["BAMLH0A0HYM2"][-1][0] if fred.get("BAMLH0A0HYM2") else None),
        _sc_item("st_ami", "stress", "Stress & Depth", "ETF Amihud Illiquidity (Z)", "SPY/TLT/HYG", st_ami_comp_z, st_ami_comp_z, st_ami_score, lambda v: f"{v:+.2f}σ", "", "Secondary-market depth stress proxy (higher=better)", yahoo["spy"][-1]["date"] if yahoo.get("spy") else None),
    ]

    # Daily TGA + Backstops slice (from 2018-01-01)
    srf_map = dict(srf_rows)
    tga_daily_rows = [
        {"date": d, "tga_b": rnum(v, 1), "srf_b": rnum(srf_map.get(d, 0.0), 2)}
        for d, v in tga_daily
        if d >= "2018-01-01"
    ]

    # Downsample SOMA to weekly (Wednesdays / available dates >= 2008)
    soma_trimmed = [r for r in soma_rows if r["date"] >= "2008-01-01"]

    # Monthly OFR MMF holdings breakdown
    mmf_tot_m = dict(ofr_stfm.get("mmf_tot", []))
    mmf_rep_m = dict(ofr_stfm.get("mmf_repo_tot", []))
    mmf_rrp_m = dict(ofr_stfm.get("mmf_rrp", []))
    mmf_tsy_m = dict(ofr_stfm.get("mmf_tsy", []))
    mmf_dates = sorted(mmf_tot_m.keys())
    ofr_mmf_rows = [
        {
            "date": d,
            "tot_t": rnum(mmf_tot_m[d] / 1e12, 3),
            "tsy_t": rnum(mmf_tsy_m[d] / 1e12, 3) if d in mmf_tsy_m else None,
            "priv_repo_t": rnum((mmf_rep_m[d] - mmf_rrp_m.get(d, 0.0)) / 1e12, 3) if d in mmf_rep_m else None,
            "rrp_t": rnum(mmf_rrp_m[d] / 1e12, 3) if d in mmf_rrp_m else None,
        }
        for d in mmf_dates
    ]

    # Daily OFR FSI (trimmed to weekly/bi-daily if huge, actually ~4,400 daily rows from 2009 -> ~120KB, fine to sample every 3rd? Keep last 10Y daily or weekly pre-2020 + daily 2020+ for crisp offline size!)
    ofr_fsi_compact = [
        r for idx_f, r in enumerate(ofr_fsi)
        if r["date"] >= "2020-01-01" or idx_f % 5 == 0
    ]

    # Daily ETF Amihud (weekly pre-2020, daily 2020+)
    ami_spy_m = {r["date"]: r for r in ami_spy}
    ami_tlt_m = {r["date"]: r for r in ami_tlt}
    ami_hyg_m = {r["date"]: r for r in ami_hyg}
    ami_all_d = sorted(set(ami_spy_m.keys()) & set(ami_tlt_m.keys()))
    ami_daily_rows = [
        {
            "date": d,
            "spy": ami_spy_m[d]["amihud"],
            "tlt": ami_tlt_m[d]["amihud"],
            "hyg": ami_hyg_m[d]["amihud"] if d in ami_hyg_m else None,
            "spy_dvol": ami_spy_m[d]["dvol_b"],
            "tlt_dvol": ami_tlt_m[d]["dvol_b"],
            "hyg_dvol": ami_hyg_m[d]["dvol_b"] if d in ami_hyg_m else None,
        }
        for idx_a, d in enumerate(ami_all_d)
        if d >= "2020-01-01" or idx_a % 5 == 0
    ]

    # Compact daily SOFR (last 5Y full daily, earlier every 2nd day — actually 2018-2026 is only ~2,150 rows!)
    sofr_daily_compact = sofr_daily_raw

    # Latest KPI Snapshot
    last_nl = _last_val(fed_netliq)[1]
    last_nl_4w_b = _last_val(fed_nl_4w_b)[1]
    last_nl_13w_b = _last_val(fed_nl_13w_b)[1]
    last_res_gdp = _last_val(fed_res_gdp)[1]
    last_wres = _last_val(fed_wresbal)[1]
    last_si = sofr_daily_raw[-1]["sofr_iorb"] if sofr_daily_raw else None
    last_p99 = sofr_daily_raw[-1]["p99_iorb"] if sofr_daily_raw else None
    last_g5 = _last_val(gl_g5_usd)[1]
    last_g5_yoy = _last_val(gl_g5_yoy)[1]
    last_move = _last_val(st_move)[1]
    last_fsi = ofr_fsi[-1]["fsi"] if ofr_fsi else None

    kpis = {
        "fed_netliq_t": rnum(last_nl, 2),
        "fed_netliq_date": latest_tga_d or latest_walcl_d,
        "fed_netliq_4w_b": rnum(last_nl_4w_b, 0),
        "fed_netliq_13w_b": rnum(last_nl_13w_b, 0),
        "fed_walcl_t": rnum(_last_val(fed_walcl)[1], 2),
        "fed_tga_b": rnum(tga_daily[-1][1] if tga_daily else ((_last_val(fed_tga)[1] or 0) * 1000), 0),
        "fed_rrp_b": rnum((_last_val(fed_rrp)[1] or 0) * 1000, 1),
        "res_gdp_pct": rnum(last_res_gdp, 2),
        "res_t": rnum(last_wres, 2),
        "res_date": latest_walcl_d,
        "sofr_iorb_bps": rnum(last_si, 1),
        "sofr_p99_iorb_bps": rnum(last_p99, 1),
        "sofr_rate": sofr_daily_raw[-1]["sofr"] if sofr_daily_raw else None,
        "sofr_date": latest_sofr_d,
        "g5_m2_t": rnum(last_g5, 1),
        "g5_m2_yoy": rnum(last_g5_yoy, 2),
        "g5_date": cn_m2[-1]["date"] if cn_m2 else latest_m2_d,
        "move": rnum(last_move, 1),
        "move_date": latest_move_d,
        "ofr_fsi": rnum(last_fsi, 2),
        "ofr_date": latest_ofr_d,
    }

    pillar_summary = {
        "fed": {"label": "Fed Balance Sheet", "weight": 25, "score": rnum(p_fed[last_idx], 1), "regime": classify_regime(p_fed[last_idx])},
        "repo": {"label": "Repo & Plumbing", "weight": 20, "score": rnum(p_repo[last_idx], 1), "regime": classify_regime(p_repo[last_idx])},
        "money": {"label": "Money & Credit", "weight": 15, "score": rnum(p_money[last_idx], 1), "regime": classify_regime(p_money[last_idx])},
        "global": {"label": "Global Liquidity", "weight": 20, "score": rnum(p_global[last_idx], 1), "regime": classify_regime(p_global[last_idx])},
        "stress": {"label": "Stress & Depth", "weight": 20, "score": rnum(p_stress[last_idx], 1), "regime": classify_regime(p_stress[last_idx])},
    }

    counts = {"ok": 0, "cool": 0, "warn": 0, "orange": 0, "alert": 0}
    for sc in scorecard:
        lvl = sc["signal"]["level"]
        if lvl in counts:
            counts[lvl] += 1

    dataset = {
        "meta": {
            "repo_owner": REPO_OWNER,
            "repo_name": REPO_NAME,
            "workflow_file": WORKFLOW_FILE,
            "dashboard_url": DASHBOARD_URL,
            "generated_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "generated_at_hkt": now_hkt.strftime("%Y-%m-%d %H:%M HKT"),
            "as_of_date": end_iso,
            "const_fx_ref_date": CONST_FX_REF_DATE,
            "indicator_count": len(scorecard),
            "source_status": source_status,
        },
        "composite": {
            "overall_score": rnum(ov_now, 1),
            "overall_regime": classify_regime(ov_now),
            "impulse_4w": rnum(imp_4w, 1),
            "impulse_13w": rnum(imp_13w, 1),
            "impulse_label": imp_label,
            "pillars": pillar_summary,
            "counts": counts,
        },
        "kpis": kpis,
        "recessions": extract_recession_spans(fred.get("USREC", [])),
        "scorecard": scorecard,
        "series": {
            "composite": composite_rows,
            "overlay": overlay_rows,
            "fed": fed_rows,
            "tga_daily": tga_daily_rows,
            "soma": soma_trimmed,
            "sofr_daily": sofr_daily_compact,
            "repo_weekly": repo_weekly_rows,
            "money": money_rows,
            "ofr_mmf": ofr_mmf_rows,
            "global": global_rows,
            "stress": stress_rows,
            "ofr_fsi": ofr_fsi_compact,
            "amihud": ami_daily_rows,
        },
    }
    dataset["observations"] = build_key_observations(dataset)
    return dataset


# =========================== KEY OBSERVATIONS ENGINE ===========================

def build_key_observations(dataset: Dict[str, Any]) -> Dict[str, Any]:
    """Generate dynamic, data-driven liquidity commentary strictly from the live dataset."""
    m = dataset.get("meta") or {}
    c = dataset.get("composite") or {}
    k = dataset.get("kpis") or {}
    sc_rows: List[Dict[str, Any]] = dataset.get("scorecard") or []
    ser = dataset.get("series") or {}

    def last_row(key: str) -> Dict[str, Any]:
        arr = ser.get(key) or []
        return arr[-1] if arr else {}

    def last_non_null(key: str, field: str) -> Optional[float]:
        for row in reversed(ser.get(key) or []):
            v = row.get(field)
            if isinstance(v, (int, float)) and math.isfinite(v):
                return float(v)
        return None

    def fv(v: Any, spec: str = ".1f", prefix: str = "", suffix: str = "") -> str:
        if v is None or not isinstance(v, (int, float)) or not math.isfinite(v):
            return "—"
        s = format(float(v), spec)
        if prefix and s and s[0] in "+-":
            return f"{s[0]}{prefix}{s[1:]}{suffix}"
        return f"{prefix}{s}{suffix}"

    def level_of(score: Optional[float]) -> str:
        if score is None:
            return "warn"
        if score >= 80:
            return "ok"
        if score >= 60:
            return "cool"
        if score >= 40:
            return "warn"
        if score >= 20:
            return "orange"
        return "alert"

    fed_l = last_row("fed")
    sofr_l = last_row("sofr_daily")
    repo_l = last_row("repo_weekly")
    mon_l = last_row("money")
    mmf_l = last_row("ofr_mmf")
    glob_l = last_row("global")
    str_l = last_row("stress")
    fsi_l = last_row("ofr_fsi")

    sc_by_id: Dict[str, Dict[str, Any]] = {r.get("id", ""): r for r in sc_rows}
    scored = [r for r in sc_rows if isinstance(r.get("score"), (int, float)) and math.isfinite(r["score"])]
    scored_desc = sorted(scored, key=lambda r: float(r["score"]), reverse=True)
    scored_asc = sorted(scored, key=lambda r: float(r["score"]))

    def _pack_driver(r: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "id": r.get("id"),
            "label": r.get("label", "—"),
            "display_val": r.get("display_val", "—"),
            "score": rnum(r.get("score"), 1),
            "z_score": rnum(r.get("z_score"), 2),
            "pillar_key": r.get("pillar_key", "all"),
            "signal": r.get("signal") or {"label": "N/A", "level": "neutral", "color": "#94a3b8"},
        }

    top_drivers = [_pack_driver(r) for r in scored_desc[:3]]
    top_drags = [_pack_driver(r) for r in scored_asc[:3]]

    counts = c.get("counts") or {}
    breadth = {
        "supportive": int(counts.get("ok", 0)) + int(counts.get("cool", 0)),
        "neutral": int(counts.get("warn", 0)),
        "tight": int(counts.get("orange", 0)) + int(counts.get("alert", 0)),
        "total": len(sc_rows),
    }

    pillars = c.get("pillars") or {}
    p_list = [(pk, p) for pk, p in pillars.items() if isinstance(p.get("score"), (int, float))]
    best_p = max(p_list, key=lambda x: float(x[1]["score"]))[1] if p_list else None
    worst_p = min(p_list, key=lambda x: float(x[1]["score"]))[1] if p_list else None

    ov_score = c.get("overall_score")
    ov_reg = (c.get("overall_regime") or {}).get("label", "N/A")
    imp_4w = c.get("impulse_4w")
    imp_13w = c.get("impulse_13w")
    imp_lbl = (c.get("impulse_label") or "Stable").lower()
    headline = (
        f"Aggregate market liquidity sits at {fv(ov_score, '.1f')}/100 ({ov_reg}), "
        f"with a {imp_lbl} impulse (4W: {fv(imp_4w, '+.1f')} pts, 13W: {fv(imp_13w, '+.1f')} pts) "
        f"and {breadth['supportive']}/{breadth['total']} indicators supportive versus {breadth['tight']} tightening/stressed."
    )
    if best_p and worst_p:
        headline += (
            f" {best_p.get('label')} leads ({fv(best_p.get('score'), '.1f')}/100), "
            f"while {worst_p.get('label')} lags ({fv(worst_p.get('score'), '.1f')}/100)."
        )

    # 1. Fed Balance Sheet & Reserves
    fed_score = (pillars.get("fed") or {}).get("score")
    rrp_b = k.get("fed_rrp_b")
    res_gdp = k.get("res_gdp_pct")
    if res_gdp is not None and res_gdp >= 10.0:
        res_band = "above the 10% ample threshold"
    elif res_gdp is not None and res_gdp >= 9.0:
        res_band = "in the 9–10% watch zone"
    elif res_gdp is not None and res_gdp >= 8.0:
        res_band = "inside the lower 8–9% watch band approaching scarcity"
    else:
        res_band = "below the 8% scarcity threshold"
    rrp_note = (
        f"With ON RRP virtually depleted at {fv(rrp_b, '.1f', '$', 'B')}, Treasury TGA swings "
        f"(currently {fv(k.get('fed_tga_b'), ',.0f', '$', 'B')}) now pass directly through to bank reserves dollar-for-dollar."
        if (rrp_b is not None and rrp_b < 50.0)
        else f"ON RRP still buffers {fv(rrp_b, '.1f', '$', 'B')} alongside a {fv(k.get('fed_tga_b'), ',.0f', '$', 'B')} TGA balance."
    )
    bs_b = fed_l.get("backstop_b")
    srf_b = fed_l.get("srf_b")
    dw_b = fed_l.get("dw_b")
    swpt_b = fed_l.get("swpt_b")
    fed_body = (
        f"Fed Net Liquidity (WALCL − TGA − ON RRP) stands at {fv(k.get('fed_netliq_t'), '.2f', '$', 'T')} "
        f"(4W: {fv(k.get('fed_netliq_4w_b'), '+,.0f', '$', 'B')}, 13W: {fv(k.get('fed_netliq_13w_b'), '+,.0f', '$', 'B')}, "
        f"YoY: {fv(fed_l.get('nl_yoy_pct'), '+.2f', '', '%')}). "
        f"Bank reserves sit at {fv(k.get('res_t'), '.2f', '$', 'T')} ({fv(res_gdp, '.2f', '', '%')} of GDP), {res_band}. "
        f"{rrp_note} Emergency backstops total {fv(bs_b, '.1f', '$', 'B')} "
        f"(SRF {fv(srf_b, '.1f', '$', 'B')}, Discount Window {fv(dw_b, '.1f', '$', 'B')}, FX Swaps {fv(swpt_b, '.1f', '$', 'B')})."
    )

    # 2. Repo & Funding Plumbing
    repo_score = (pillars.get("repo") or {}).get("score")
    si_d = sofr_l.get("sofr_iorb")
    si_5d = repo_l.get("sofr_iorb")
    p99_iorb = sofr_l.get("p99_iorb")
    p99_p1 = sofr_l.get("p99_p1")
    st_5d = repo_l.get("sofr_tgcr")
    cp_spr = repo_l.get("cp_fin_tbill")
    pd_pos = repo_l.get("pd_pos_b")
    pd_fails = repo_l.get("pd_fails_b")
    si_tone = (
        "pointing to active secured-funding pressure above the reserve rate"
        if (si_d is not None and si_d >= 5.0)
        else "remaining contained near the Fed's administered floor"
        if (si_d is not None and si_d <= 1.0)
        else "trading modestly positive as cash cushions thin"
    )
    repo_body = (
        f"Daily SOFR − IORB printed {fv(si_d, '+.1f', '', ' bps')} (5D MA: {fv(si_5d, '+.1f', '', ' bps')}), {si_tone}. "
        f"Tail stress shows 99th-pct SOFR at {fv(p99_iorb, '+.1f', '', ' bps')} vs. IORB with a {fv(p99_p1, '.1f', '', ' bps')} intraday 99th–1st range; "
        f"cleared-minus-tri-party SOFR − TGCR averages {fv(st_5d, '+.1f', '', ' bps')}. "
        f"Primary dealers carry {fv(pd_pos, ',.1f', '$', 'B')} in net Treasuries with {fv(pd_fails, '.1f', '$', 'B')} in fails-to-deliver, "
        f"while 3M Financial CP − T-Bill sits at {fv(cp_spr, '+.1f', '', ' bps')}."
    )

    # 3. Broad Money, Bank Credit & MMFs
    mon_score = (pillars.get("money") or {}).get("score")
    m2_yoy = mon_l.get("m2_yoy")
    m2_3m = mon_l.get("m2_3m_ann")
    bkcr_yoy = mon_l.get("bkcr_yoy")
    ci_yoy = mon_l.get("ci_yoy")
    sloos = mon_l.get("sloos")
    mmf_tot = mmf_l.get("tot_t") if mmf_l.get("tot_t") is not None else mon_l.get("mmf_tot_t")
    mmf_tsy = mmf_l.get("tsy_t")
    mmf_repo = mmf_l.get("priv_repo_t")
    sloos_desc = (
        "near neutral — removing a major credit headwind"
        if (sloos is not None and -5.0 <= sloos <= 5.0)
        else "net easing lending standards"
        if (sloos is not None and sloos < -5.0)
        else "net tightening lending standards"
    )
    mon_body = (
        f"US M2 is expanding {fv(m2_yoy, '+.2f', '', '%')} YoY ({fv(m2_3m, '+.2f', '', '%')} 3M annualized) "
        f"to {fv(mon_l.get('m2_t'), '.2f', '$', 'T')}, supported by private credit creation: "
        f"commercial bank credit is up {fv(bkcr_yoy, '+.2f', '', '%')} YoY and C&I loans are growing {fv(ci_yoy, '+.2f', '', '%')} YoY. "
        f"Fed SLOOS stands at {fv(sloos, '+.1f', '', '%')} ({sloos_desc}). "
        f"Money Market Fund dry powder holds {fv(mmf_tot, '.2f', '$', 'T')}"
        + (
            f" (OFR mix: {fv(mmf_tsy, '.2f', '$', 'T')} Treasuries, {fv(mmf_repo, '.2f', '$', 'T')} private repo)."
            if (mmf_tsy is not None and mmf_repo is not None)
            else "."
        )
    )

    # 4. Global Liquidity & Offshore USD
    gl_score = (pillars.get("global") or {}).get("score")
    g5_yoy = glob_l.get("g5_yoy")
    g5_cfx_yoy = glob_l.get("g5_cfx_yoy")
    g5_3m = glob_l.get("g5_3m_ann")
    g3_yoy = glob_l.get("g3_yoy")
    g3_cfx_yoy = glob_l.get("g3_cfx_yoy")
    cn_m2 = glob_l.get("cn_m2_yoy")
    cn_m1 = glob_l.get("cn_m1_yoy")
    usd_6m = glob_l.get("dtwex_26w")
    st_b = glob_l.get("stables_b")
    st_yoy = glob_l.get("stables_yoy")
    fx_note = (
        f"Constant-FX G5 YoY is {fv(g5_cfx_yoy, '+.2f', '', '%')}, indicating FX swings are modestly boosting USD totals."
        if (g5_yoy is not None and g5_cfx_yoy is not None and g5_yoy > g5_cfx_yoy + 0.15)
        else f"Constant-FX G5 YoY is {fv(g5_cfx_yoy, '+.2f', '', '%')}, indicating USD strength is weighing on translated liquidity."
        if (g5_yoy is not None and g5_cfx_yoy is not None and g5_yoy < g5_cfx_yoy - 0.15)
        else f"Constant-FX G5 YoY closely matches at {fv(g5_cfx_yoy, '+.2f', '', '%')}."
    )
    gl_body = (
        f"Global G5 broad money totals {fv(glob_l.get('g5_usd'), '.1f', '$', 'T')} USD "
        f"({fv(g5_yoy, '+.2f', '', '%')} YoY, {fv(g5_3m, '+.2f', '', '%')} 3M ann.). {fx_note} "
        f"G3 central bank balance sheets are {fv(g3_yoy, '+.2f', '', '%')} YoY in USD ({fv(g3_cfx_yoy, '+.2f', '', '%')} constant-FX). "
        f"China M2 grows {fv(cn_m2, '+.1f', '', '%')} YoY (M1: {fv(cn_m1, '+.1f', '', '%')}), "
        f"while Broad USD moved {fv(usd_6m, '+.2f', '', '%')} over 6M ({'tightening' if (usd_6m or 0) > 1.0 else 'easing' if (usd_6m or 0) < -1.0 else 'neutral for'} offshore dollar funding) "
        f"and USD stablecoins stand at {fv(st_b, '.1f', '$', 'B')} ({fv(st_yoy, '+.1f', '', '%')} YoY)."
    )

    # 5. Collateral Volatility, Stress & Market Depth
    st_score = (pillars.get("stress") or {}).get("score")
    move_v = k.get("move")
    vix_r = str_l.get("vix_ratio")
    fsi_v = k.get("ofr_fsi")
    fsi_cats = [
        ("Credit", fsi_l.get("credit")),
        ("Equity Val.", fsi_l.get("equity_val")),
        ("Safe Assets", fsi_l.get("safe_assets")),
        ("Funding", fsi_l.get("funding")),
        ("Volatility", fsi_l.get("volatility")),
    ]
    fsi_cats_ok = [(nm, val) for nm, val in fsi_cats if isinstance(val, (int, float))]
    top_fsi_cat = max(fsi_cats_ok, key=lambda x: x[1]) if fsi_cats_ok else None
    nfci_v = str_l.get("nfci")
    stl_v = str_l.get("stlfsi")
    hy_oas = str_l.get("hy_oas")
    hy_sc = sc_by_id.get("st_hy") or {}
    ami_z = str_l.get("ami_comp_z")
    fsi_detail = (
        f" (least-loose sub-component: {top_fsi_cat[0]} at {fv(top_fsi_cat[1], '+.2f')})"
        if top_fsi_cat
        else ""
    )
    st_body = (
        f"Treasury volatility MOVE is {fv(move_v, '.1f')} (benign collateral-haircut backdrop below 100) "
        f"with VIX/VIX3M at {fv(vix_r, '.3f')} ({'in contango — calm' if (vix_r or 0) < 1.0 else 'INVERTED — acute stress'}). "
        f"OFR FSI prints {fv(fsi_v, '+.2f')}{fsi_detail}, Chicago Fed NFCI is {fv(nfci_v, '+.3f')}, and STLFSI4 is {fv(stl_v, '+.3f')}. "
        f"Credit spreads show HY OAS at {fv(hy_oas, '.2f', '', '%')} (trailing 5Y liquidity Z: {fv(hy_sc.get('z_score'), '+.2f')}σ), "
        f"while composite ETF Amihud depth Z stands at {fv(ami_z, '+.2f')}σ."
    )

    # 6. Key Watchpoints & Regime Triggers
    drag_phrases = [
        f"{d['label']} ({d['display_val']}, Z {fv(d['z_score'], '+.2f')}σ)"
        for d in top_drags
    ]
    watch_sev = "alert" if any((d.get("score") or 50) < 20 for d in top_drags) else "orange" if any((d.get("score") or 50) < 35 for d in top_drags) else "warn"
    watch_body = (
        f"Current biggest drags: {', '.join(drag_phrases) if drag_phrases else 'none flagged'}. "
        f"Regime-shift watchpoints to the downside: bank reserves slipping below 8.5% of GDP, sustained SOFR − IORB above +10 bps "
        f"outside quarter-end, MOVE breaking above 110, or OFR FSI crossing above 0. "
        f"Upside shift toward Ample (>60): reserves stabilizing ≥9.5% GDP, softer Broad USD, and re-accelerating G5 3M money impulse."
    )

    items = [
        {
            "id": "obs_fed",
            "pillar_key": "fed",
            "pillar_label": "Fed Balance Sheet",
            "title": "Reserve Cushion Thinning Near Watch Threshold",
            "severity": level_of(fed_score),
            "metric_badge": f"NL {fv(k.get('fed_netliq_t'), '.2f', '$', 'T')} · {fv(res_gdp, '.2f', '', '%')} GDP",
            "body": fed_body,
        },
        {
            "id": "obs_repo",
            "pillar_key": "repo",
            "pillar_label": "Repo & Plumbing",
            "title": "Overnight Repo Spreads & Tail Dispersion Check",
            "severity": level_of(repo_score),
            "metric_badge": f"SOFR−IORB {fv(si_d, '+.1f', '', ' bps')}",
            "body": repo_body,
        },
        {
            "id": "obs_money",
            "pillar_key": "money",
            "pillar_label": "Money & Credit",
            "title": "Domestic Credit & Money Remain the Main Tailwind",
            "severity": level_of(mon_score),
            "metric_badge": f"M2 {fv(m2_yoy, '+.2f', '', '%')} · C&I {fv(ci_yoy, '+.1f', '', '%')}",
            "body": mon_body,
        },
        {
            "id": "obs_global",
            "pillar_key": "global",
            "pillar_label": "Global Liquidity",
            "title": "Global G5 Money Growing Modestly Amid Firm USD",
            "severity": level_of(gl_score),
            "metric_badge": f"G5 {fv(g5_yoy, '+.2f', '', '%')} YoY",
            "body": gl_body,
        },
        {
            "id": "obs_stress",
            "pillar_key": "stress",
            "pillar_label": "Stress & Depth",
            "title": "Calm Vol & Systemic Stress vs. Credit-Spread Z-Score",
            "severity": level_of(st_score),
            "metric_badge": f"MOVE {fv(move_v, '.1f')} · FSI {fv(fsi_v, '+.2f')}",
            "body": st_body,
        },
        {
            "id": "obs_watch",
            "pillar_key": "watch",
            "pillar_label": "Watchpoints",
            "title": "Key Drags & Regime-Shift Triggers",
            "severity": watch_sev,
            "metric_badge": f"{breadth['tight']} tight · {breadth['supportive']} supportive",
            "body": watch_body,
        },
    ]

    # Dynamically refine titles so commentary never contradicts live regime state
    if res_gdp is not None and res_gdp >= 10.0:
        items[0]["title"] = "Ample Reserve Cushion Supports Base Liquidity"
    elif res_gdp is not None and res_gdp < 8.5:
        items[0]["title"] = "Reserves Approaching Scarcity Threshold"
    if si_d is not None and si_d <= 0.0:
        items[1]["title"] = "Abundant Overnight Cash Keeps Repo Easy"
    elif si_d is not None and si_d >= 10.0:
        items[1]["title"] = "Elevated Repo Pressure Signals Funding Stress"
    if mon_score is not None and mon_score < 45.0:
        items[2]["title"] = "Private Money & Bank Credit Creation Softening"
    if g5_3m is not None and g5_3m > 4.0 and (usd_6m or 0) <= 0:
        items[3]["title"] = "Global Money Impulse Re-Accelerating With Softer USD"
    if (move_v or 0) >= 110.0 or (fsi_v or -1.0) > 0.0:
        items[4]["title"] = "Elevated Collateral Vol & Systemic Stress"

    return {
        "as_of_date": m.get("as_of_date"),
        "headline": headline,
        "breadth": breadth,
        "top_drivers": top_drivers,
        "top_drags": top_drags,
        "items": items,
    }


# =========================== EMAIL DIGEST ===========================

def render_weekly_email_html(dataset: Dict[str, Any]) -> str:
    m = dataset["meta"]
    c = dataset["composite"]
    k = dataset["kpis"]
    obs = dataset.get("observations") or build_key_observations(dataset)
    reg = c["overall_regime"]

    def esc(x: Any) -> str:
        return html_lib.escape(str(x))

    def fval(v: Any, spec: str = ".1f", prefix: str = "", suffix: str = "") -> str:
        if v is None or not isinstance(v, (int, float)) or not math.isfinite(v):
            return "—"
        return f"{prefix}{format(v, spec)}{suffix}"

    pillar_cards = ""
    for pkey in ("fed", "repo", "money", "global", "stress"):
        p = c["pillars"][pkey]
        pcol = p["regime"]["color"]
        pillar_cards += (
            f'<td style="width:20%;padding:4px;vertical-align:top;">'
            f'<div style="background:#f8fafc;border:1px solid #e2e8f0;border-top:3px solid {pcol};border-radius:8px;padding:9px 8px;text-align:center;">'
            f'<div style="font-size:10px;font-weight:700;color:#64748b;text-transform:uppercase;">{esc(p["label"])} ({p["weight"]}%)</div>'
            f'<div style="font-size:20px;font-weight:800;color:#0f172a;margin:3px 0;">{fval(p.get("score"), ".1f")}</div>'
            f'<div style="font-size:10px;font-weight:700;color:{pcol};">{esc(p["regime"]["label"])}</div>'
            f'</div></td>'
        )

    sev_color_map = {"ok": "#10b981", "cool": "#0891b2", "warn": "#d97706", "orange": "#ea580c", "alert": "#e11d48"}
    obs_rows_html = ""
    for it in (obs.get("items") or []):
        icol = sev_color_map.get(it.get("severity", "warn"), "#64748b")
        obs_rows_html += (
            f'<tr><td style="padding:7px 10px;border-bottom:1px solid #e2e8f0;border-left:3px solid {icol};font-size:11.5px;line-height:1.45;color:#334155;">'
            f'<strong style="color:#0f172a;">{esc(it.get("pillar_label",""))}: {esc(it.get("title",""))}</strong> '
            f'<span style="color:{icol};font-size:10px;font-weight:700;">({esc(it.get("metric_badge",""))})</span><br>'
            f'{esc(it.get("body",""))}'
            f'</td></tr>'
        )

    rows_html = ""
    for i, sc in enumerate(dataset["scorecard"]):
        bg = "#ffffff" if i % 2 == 0 else "#f8fafc"
        scol = sc["signal"]["color"]
        rows_html += (
            f'<tr style="background:{bg};">'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-size:12px;color:#0f172a;">'
            f'<strong>{esc(sc["label"])}</strong><br><span style="color:#64748b;font-size:10px;">{esc(sc["pillar"])} · {esc(sc["source"])}</span></td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-size:12px;text-align:right;font-weight:700;color:#0f172a;">{esc(sc["display_val"])}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-size:11px;text-align:right;color:#475569;">{esc(sc["delta_3m"])}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-size:11px;text-align:right;font-weight:700;color:#0f172a;">{fval(sc.get("score"), ".1f")}</td>'
            f'<td style="padding:7px 8px;border-bottom:1px solid #e2e8f0;font-size:10px;text-align:center;">'
            f'<span style="display:inline-block;padding:2px 7px;border-radius:999px;background:{scol}22;color:{scol};font-weight:700;">{esc(sc["signal"]["label"])}</span></td>'
            f'</tr>'
        )

    nl_4w = fval(k.get("fed_netliq_4w_b"), "+,.0f", "", "B")
    return f"""<!DOCTYPE html>
<html><body style="margin:0;padding:0;background:#f1f5f9;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
<table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#f1f5f9;padding:20px 10px;">
<tr><td align="center">
<table role="presentation" width="680" cellspacing="0" cellpadding="0" style="max-width:680px;width:100%;background:#ffffff;border-radius:12px;overflow:hidden;border:1px solid #cbd5e1;">
  <tr><td style="background:#0b1019;padding:22px 24px;color:#e8eef7;">
    <div style="font-size:11px;font-weight:700;letter-spacing:0.08em;color:#38bdf8;text-transform:uppercase;">Weekly Market Liquidity Briefing</div>
    <h1 style="margin:6px 0 4px;font-size:22px;color:#ffffff;">Market Liquidity Monitor</h1>
    <div style="font-size:12px;color:#93a4bd;">Refreshed {esc(m["generated_at_hkt"])} · As of {esc(m["as_of_date"])} · 100% Keyless Public Feeds</div>
  </td></tr>
  <tr><td style="padding:18px 24px;">
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#f8fafc;border:1px solid #e2e8f0;border-left:5px solid {reg["color"]};border-radius:8px;">
      <tr>
        <td style="padding:14px 16px;">
          <div style="font-size:11px;font-weight:700;color:#64748b;text-transform:uppercase;">Composite Market Liquidity Index (0–100)</div>
          <div style="font-size:32px;font-weight:800;color:#0f172a;line-height:1.15;">{fval(c.get("overall_score"), ".1f")} <span style="font-size:14px;font-weight:700;color:{reg["color"]};">· {esc(reg["label"])}</span></div>
          <div style="font-size:12px;color:#475569;margin-top:4px;">4W Impulse: <strong>{fval(c.get("impulse_4w"), "+.1f")}</strong> pts · 13W Impulse: <strong>{fval(c.get("impulse_13w"), "+.1f")}</strong> pts ({esc(c["impulse_label"])})</div>
        </td>
        <td style="padding:14px 16px;text-align:right;vertical-align:middle;">
          <a href="{esc(m["dashboard_url"])}" style="display:inline-block;background:#0284c7;color:#ffffff;text-decoration:none;font-size:13px;font-weight:700;padding:10px 16px;border-radius:8px;">Open Live Dashboard &#8599;</a>
        </td>
      </tr>
    </table>
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="margin-top:14px;">
      <tr>{pillar_cards}</tr>
    </table>
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="margin-top:14px;border-collapse:collapse;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;">
      <tr>
        <td style="padding:10px 12px;border-right:1px solid #e2e8f0;font-size:11px;color:#475569;"><strong>Fed Net Liq:</strong><br><span style="font-size:15px;font-weight:800;color:#0f172a;">{fval(k.get("fed_netliq_t"), ".2f", "$", "T")}</span> ({nl_4w} 4W)</td>
        <td style="padding:10px 12px;border-right:1px solid #e2e8f0;font-size:11px;color:#475569;"><strong>Reserves % GDP:</strong><br><span style="font-size:15px;font-weight:800;color:#0f172a;">{fval(k.get("res_gdp_pct"), ".2f", "", "%")}</span> ({fval(k.get("res_t"), ".2f", "$", "T")})</td>
        <td style="padding:10px 12px;border-right:1px solid #e2e8f0;font-size:11px;color:#475569;"><strong>SOFR − IORB:</strong><br><span style="font-size:15px;font-weight:800;color:#0f172a;">{fval(k.get("sofr_iorb_bps"), "+.1f", "", " bps")}</span></td>
        <td style="padding:10px 12px;border-right:1px solid #e2e8f0;font-size:11px;color:#475569;"><strong>Global G5 M2:</strong><br><span style="font-size:15px;font-weight:800;color:#0f172a;">{fval(k.get("g5_m2_yoy"), "+.2f", "", "%")}</span> ({fval(k.get("g5_m2_t"), ".1f", "$", "T")})</td>
        <td style="padding:10px 12px;font-size:11px;color:#475569;"><strong>MOVE / OFR FSI:</strong><br><span style="font-size:15px;font-weight:800;color:#0f172a;">{fval(k.get("move"), ".1f")} / {fval(k.get("ofr_fsi"), "+.2f")}</span></td>
      </tr>
    </table>
    <h2 style="margin:18px 0 8px;font-size:14px;color:#0f172a;">Key Observations</h2>
    <p style="margin:0 0 8px;font-size:12px;color:#334155;line-height:1.45;">{esc(obs.get("headline",""))}</p>
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;">
      {obs_rows_html}
    </table>
    <h2 style="margin:18px 0 8px;font-size:14px;color:#0f172a;">{len(dataset["scorecard"])}-Indicator Liquidity Scorecard</h2>
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;border:1px solid #e2e8f0;">
      <tr style="background:#0f172a;color:#e2e8f0;font-size:10px;text-transform:uppercase;">
        <th style="padding:7px 8px;text-align:left;">Indicator</th>
        <th style="padding:7px 8px;text-align:right;">Latest</th>
        <th style="padding:7px 8px;text-align:right;">3M Δ</th>
        <th style="padding:7px 8px;text-align:right;">Score</th>
        <th style="padding:7px 8px;text-align:center;">Signal</th>
      </tr>
      {rows_html}
    </table>
    <p style="margin:14px 0 0;font-size:11px;color:#64748b;line-height:1.5;">
      <strong>Attachment:</strong> <code>market_liquidity_dashboard.html</code> is attached for offline viewing (zero CDN dependencies, full interactive SVG charts &amp; crosshairs). Higher Composite Score (0–100) indicates more abundant / easing liquidity; lower score indicates tighter / stressed conditions. Not investment advice.
    </p>
  </td></tr>
</table>
</td></tr></table>
</body></html>
"""


# =========================== SELF-CONTAINED HTML DASHBOARD ===========================

HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Market Liquidity Monitor — Fed, Repo, Global M2 &amp; Collateral Stress</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='7' fill='%230b1019'/%3E%3Cpath d='M5 23 L11 17 L16 20 L22 10 L27 12' fill='none' stroke='%2322d3ee' stroke-width='2.8' stroke-linecap='round' stroke-linejoin='round'/%3E%3Ccircle cx='22' cy='10' r='2.6' fill='%2310b981'/%3E%3C/svg%3E">
<meta name="description" content="Zero-dependency interactive Market Liquidity Monitor tracking Fed Balance Sheet, Repo Plumbing, Broad Money &amp; Bank Credit, Global G5 Liquidity, and Collateral Volatility / Market Depth from live keyless public feeds.">
<script>
  try {
    const _t = localStorage.getItem("mkt-liq-theme");
    if (_t === "light" || _t === "dark") document.documentElement.setAttribute("data-theme", _t);
  } catch (_) {}
</script>
<style>
  :root {
    --bg: #0b1019;
    --bg-elev: #121a28;
    --bg-card: #151f30;
    --bg-hover: #1b2840;
    --border: #25344d;
    --text: #e8eef7;
    --text-muted: #93a4bd;
    --text-dim: #6b7d97;
    --grid: rgba(147, 164, 189, 0.14);
    --axis: rgba(147, 164, 189, 0.38);
    --recession: rgba(239, 68, 68, 0.14);
    --accent: #38bdf8;
    --blue: #3b82f6;
    --cyan: #22d3ee;
    --emerald: #10b981;
    --amber: #f59e0b;
    --rose: #f43f5e;
    --violet: #a78bfa;
    --orange: #fb923c;
    --indigo: #818cf8;
    --slate: #94a3b8;
    --shadow: 0 8px 24px rgba(0, 0, 0, 0.28);
    --tooltip-bg: rgba(11, 16, 25, 0.96);
    --row-alt: rgba(255, 255, 255, 0.02);
  }
  [data-theme="light"] {
    --bg: #f4f6fa;
    --bg-elev: #ffffff;
    --bg-card: #ffffff;
    --bg-hover: #eef2f8;
    --border: #dce3ee;
    --text: #0f172a;
    --text-muted: #475569;
    --text-dim: #64748b;
    --grid: rgba(15, 23, 42, 0.08);
    --axis: rgba(15, 23, 42, 0.26);
    --recession: rgba(225, 29, 72, 0.10);
    --accent: #0284c7;
    --blue: #2563eb;
    --cyan: #0891b2;
    --emerald: #059669;
    --amber: #d97706;
    --rose: #e11d48;
    --violet: #7c3aed;
    --orange: #ea580c;
    --indigo: #4f46e5;
    --slate: #64748b;
    --shadow: 0 4px 16px rgba(15, 23, 42, 0.07);
    --tooltip-bg: rgba(255, 255, 255, 0.98);
    --row-alt: rgba(15, 23, 42, 0.025);
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, Helvetica, Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.45;
    font-variant-numeric: tabular-nums;
    min-height: 100vh;
  }
  .container { max-width: 1480px; margin: 0 auto; padding: 20px 22px 52px; }
  header {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
    gap: 16px; padding-bottom: 16px; margin-bottom: 16px; border-bottom: 1px solid var(--border);
  }
  .brand h1 {
    font-size: 1.48rem; font-weight: 700; letter-spacing: -0.02em;
    display: flex; align-items: center; gap: 10px; flex-wrap: wrap;
  }
  .badge-live {
    font-size: 0.7rem; font-weight: 600; text-transform: uppercase; letter-spacing: 0.06em;
    padding: 3px 8px; border-radius: 999px;
    background: rgba(16, 185, 129, 0.14); color: var(--emerald); border: 1px solid rgba(16, 185, 129, 0.35);
  }
  .subtitle { margin-top: 4px; font-size: 0.82rem; color: var(--text-muted); }
  .controls { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
  .btn-group {
    display: inline-flex; background: var(--bg-elev); border: 1px solid var(--border);
    border-radius: 8px; padding: 2px;
  }
  .btn-group button {
    background: transparent; border: none; color: var(--text-muted); font-size: 0.78rem; font-weight: 600;
    padding: 6px 11px; border-radius: 6px; cursor: pointer; transition: background 0.15s, color 0.15s;
  }
  .btn-group button:hover { color: var(--text); background: var(--bg-hover); }
  .btn-group button.active { background: var(--accent); color: #fff; }
  .ctrl-btn {
    display: inline-flex; align-items: center; gap: 6px; background: var(--bg-elev);
    border: 1px solid var(--border); color: var(--text); font-size: 0.78rem; font-weight: 600;
    padding: 7px 12px; border-radius: 8px; cursor: pointer; transition: background 0.15s, border-color 0.15s;
  }
  .ctrl-btn:hover { background: var(--bg-hover); }
  .ctrl-btn.primary { border-color: rgba(56, 189, 248, 0.55); background: rgba(56, 189, 248, 0.14); color: var(--accent); }
  .ctrl-btn.primary:hover { background: rgba(56, 189, 248, 0.24); }
  .spin { display: inline-block; animation: spin 0.9s linear infinite; }
  @keyframes spin { from { transform: rotate(0deg); } to { transform: rotate(360deg); } }

  .nav-tabs { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 18px; }
  .nav-tab {
    background: var(--bg-elev); border: 1px solid var(--border); color: var(--text-muted);
    font-size: 0.82rem; font-weight: 600; padding: 7px 14px; border-radius: 999px;
    cursor: pointer; transition: all 0.15s;
  }
  .nav-tab:hover { color: var(--text); border-color: var(--accent); }
  .nav-tab.active { background: rgba(56, 189, 248, 0.16); border-color: var(--accent); color: var(--accent); }

  .kpi-grid { display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); gap: 11px; margin-bottom: 20px; }
  @media (max-width: 1280px) { .kpi-grid { grid-template-columns: repeat(3, minmax(0, 1fr)); } }
  @media (max-width: 680px) { .kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  @media (max-width: 440px) { .kpi-grid { grid-template-columns: 1fr; } }
  .kpi-card {
    background: var(--bg-card); border: 1px solid var(--border); border-radius: 12px;
    padding: 13px 14px; box-shadow: var(--shadow); display: flex; flex-direction: column; gap: 3px;
  }
  .kpi-top { display: flex; align-items: center; justify-content: space-between; gap: 6px; }
  .kpi-label { font-size: 0.69rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--text-muted); }
  .kpi-date { font-size: 0.68rem; color: var(--text-dim); white-space: nowrap; }
  .kpi-value { font-size: 1.44rem; font-weight: 700; letter-spacing: -0.02em; margin-top: 2px; }
  .kpi-sub { font-size: 0.72rem; color: var(--text-muted); display: flex; flex-wrap: wrap; gap: 5px; align-items: center; }
  .meter-track { width: 100%; height: 5px; border-radius: 999px; background: var(--grid); overflow: hidden; margin-top: 4px; }
  .meter-fill { height: 100%; border-radius: 999px; transition: width 0.35s ease; }

  .pill {
    font-size: 0.68rem; font-weight: 700; padding: 2px 7px; border-radius: 999px;
    display: inline-flex; align-items: center; white-space: nowrap;
  }
  .pill-ok { background: rgba(16, 185, 129, 0.16); color: var(--emerald); }
  .pill-cool { background: rgba(34, 211, 238, 0.16); color: var(--cyan); }
  .pill-warn { background: rgba(245, 158, 11, 0.18); color: var(--amber); }
  .pill-orange { background: rgba(251, 146, 60, 0.18); color: var(--orange); }
  .pill-alert { background: rgba(244, 63, 94, 0.18); color: var(--rose); }
  .pill-neutral { background: rgba(148, 163, 184, 0.16); color: var(--text-muted); }
  .pill-fed { background: rgba(56, 189, 248, 0.14); color: var(--accent); }
  .pill-repo { background: rgba(167, 139, 250, 0.16); color: var(--violet); }
  .pill-money { background: rgba(16, 185, 129, 0.14); color: var(--emerald); }
  .pill-global { background: rgba(245, 158, 11, 0.15); color: var(--amber); }
  .pill-stress { background: rgba(244, 63, 94, 0.14); color: var(--rose); }

  .pillar-strip { display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); gap: 10px; margin-bottom: 18px; }
  @media (max-width: 980px) { .pillar-strip { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  .pillar-mini {
    background: var(--bg-card); border: 1px solid var(--border); border-radius: 10px;
    padding: 10px 12px; display: flex; flex-direction: column; gap: 3px; cursor: pointer;
    transition: border-color 0.15s, background 0.15s;
  }
  .pillar-mini:hover { border-color: var(--accent); background: var(--bg-hover); }
  .pillar-mini-top { display: flex; justify-content: space-between; font-size: 0.72rem; color: var(--text-muted); font-weight: 600; }
  .pillar-mini-val { font-size: 1.22rem; font-weight: 700; display: flex; align-items: baseline; justify-content: space-between; gap: 6px; }

  .obs-panel { margin-bottom: 22px; }
  .obs-banner {
    background: var(--bg-card); border: 1px solid var(--border); border-left: 4px solid var(--amber);
    border-radius: 12px; padding: 14px 16px; box-shadow: var(--shadow); margin-bottom: 12px;
    display: flex; flex-direction: column; gap: 10px;
  }
  .obs-banner-top {
    display: flex; flex-wrap: wrap; align-items: flex-start; justify-content: space-between; gap: 10px;
  }
  .obs-headline { font-size: 0.88rem; font-weight: 600; color: var(--text); line-height: 1.48; flex: 1 1 420px; }
  .obs-breadth { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; }
  .obs-tags-row {
    display: flex; flex-wrap: wrap; gap: 10px 18px; padding-top: 9px; border-top: 1px solid var(--grid);
    font-size: 0.74rem;
  }
  .obs-tags-group { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; }
  .obs-tags-lbl { font-size: 0.7rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; color: var(--text-dim); }
  .obs-tag {
    padding: 2px 8px; border-radius: 999px; border: 1px solid var(--border); background: var(--bg-elev);
    color: var(--text-muted); font-size: 0.71rem; white-space: nowrap;
  }
  .obs-tag strong { color: var(--text); font-weight: 700; }
  .obs-tag.tailwind { border-color: rgba(16, 185, 129, 0.35); background: rgba(16, 185, 129, 0.09); }
  .obs-tag.drag { border-color: rgba(244, 63, 94, 0.35); background: rgba(244, 63, 94, 0.09); }
  .obs-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; }
  @media (max-width: 900px) { .obs-grid { grid-template-columns: 1fr; } }
  .obs-card {
    background: var(--bg-card); border: 1px solid var(--border); border-radius: 12px;
    padding: 13px 15px; box-shadow: var(--shadow); display: flex; flex-direction: column; gap: 6px;
    transition: border-color 0.15s;
  }
  .obs-card:hover { border-color: var(--accent); }
  .obs-card-head { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 6px; }
  .obs-jump { cursor: pointer; transition: opacity 0.15s; }
  .obs-jump:hover { opacity: 0.8; }
  .obs-card-title { font-size: 0.88rem; font-weight: 700; color: var(--text); letter-spacing: -0.01em; }
  .obs-card-body { font-size: 0.79rem; color: var(--text-muted); line-height: 1.5; }

  .section-block { margin-bottom: 26px; }
  .section-block.hidden { display: none; }
  .section-header {
    display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between;
    gap: 10px; margin-bottom: 12px;
  }
  .section-title { font-size: 1.12rem; font-weight: 700; letter-spacing: -0.015em; display: flex; align-items: center; gap: 8px; }
  .section-dot { width: 9px; height: 9px; border-radius: 50%; display: inline-block; }
  .section-sub { font-size: 0.8rem; color: var(--text-muted); }

  .charts-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 16px; margin-bottom: 16px; }
  @media (max-width: 980px) { .charts-grid { grid-template-columns: 1fr; } }
  .chart-card {
    background: var(--bg-card); border: 1px solid var(--border); border-radius: 12px;
    padding: 15px 16px 12px; box-shadow: var(--shadow); display: flex; flex-direction: column;
  }
  .chart-card.wide { grid-column: span 2; }
  @media (max-width: 980px) { .chart-card.wide { grid-column: span 1; } }
  .chart-head {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
    gap: 8px; margin-bottom: 6px;
  }
  .chart-title { font-size: 0.95rem; font-weight: 700; letter-spacing: -0.01em; display: inline-flex; align-items: center; gap: 6px; flex-wrap: wrap; }
  .chart-info-btn {
    display: inline-flex; align-items: center; justify-content: center;
    width: 19px; height: 19px; border-radius: 999px;
    border: 1px solid var(--border); background: var(--bg-elev);
    color: var(--text-dim); font-size: 0.7rem; font-weight: 700; line-height: 1;
    cursor: pointer; transition: color 0.15s, border-color 0.15s, background 0.15s;
    padding: 0; flex-shrink: 0;
  }
  .chart-info-btn:hover, .chart-info-btn:focus-visible {
    color: var(--accent); border-color: var(--accent); background: rgba(56, 189, 248, 0.12);
    outline: none;
  }
  .chart-meta { font-size: 0.74rem; color: var(--text-dim); }
  .chart-controls { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; }
  .chart-toggle {
    display: inline-flex; background: var(--bg-elev); border: 1px solid var(--border);
    border-radius: 7px; padding: 2px;
  }
  .chart-toggle button {
    background: transparent; border: none; color: var(--text-muted); font-size: 0.71rem; font-weight: 600;
    padding: 3px 8px; border-radius: 5px; cursor: pointer;
  }
  .chart-toggle button.active { background: var(--accent); color: #fff; }
  .chart-select {
    background: var(--bg-elev); color: var(--text); border: 1px solid var(--border);
    border-radius: 7px; padding: 4px 8px; font-size: 0.73rem; font-weight: 600; font-family: inherit;
    cursor: pointer;
  }
  .legend {
    display: flex; flex-wrap: wrap; gap: 11px; font-size: 0.73rem; color: var(--text-muted); margin-bottom: 8px;
  }
  .legend-item { display: inline-flex; align-items: center; gap: 5px; }
  .swatch { width: 11px; height: 3px; border-radius: 2px; display: inline-block; }
  .swatch.box { height: 9px; width: 9px; border-radius: 2px; }
  .swatch.dashed { background: transparent !important; border-top: 2px dashed; height: 0; }
  .chart-wrap { position: relative; width: 100%; height: 270px; }
  .chart-card.wide .chart-wrap { height: 315px; }
  .chart-wrap svg { width: 100%; height: 100%; display: block; overflow: visible; }

  .table-card {
    background: var(--bg-card); border: 1px solid var(--border); border-radius: 12px;
    padding: 16px; box-shadow: var(--shadow); margin-bottom: 16px; overflow-x: auto;
  }
  .table-toolbar {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
    gap: 10px; margin-bottom: 12px;
  }
  .filter-pills { display: flex; flex-wrap: wrap; gap: 6px; }
  .filter-pill {
    background: var(--bg-elev); border: 1px solid var(--border); color: var(--text-muted);
    font-size: 0.73rem; font-weight: 600; padding: 4px 10px; border-radius: 999px; cursor: pointer;
  }
  .filter-pill.active { background: var(--accent); border-color: var(--accent); color: #fff; }
  .search-input {
    background: var(--bg-elev); border: 1px solid var(--border); color: var(--text);
    border-radius: 7px; padding: 5px 10px; font-size: 0.78rem; min-width: 190px; font-family: inherit;
  }
  .search-input:focus { outline: none; border-color: var(--accent); }
  table.scorecard { width: 100%; border-collapse: collapse; font-size: 0.81rem; min-width: 880px; }
  table.scorecard th {
    text-align: right; font-size: 0.69rem; font-weight: 700; text-transform: uppercase;
    letter-spacing: 0.05em; color: var(--text-dim); padding: 8px 10px;
    border-bottom: 1px solid var(--border); white-space: nowrap;
  }
  table.scorecard th.left, table.scorecard td.left { text-align: left; }
  table.scorecard th.center, table.scorecard td.center { text-align: center; white-space: nowrap; }
  table.scorecard td { padding: 8px 10px; border-bottom: 1px solid var(--grid); text-align: right; vertical-align: middle; }
  table.scorecard tbody tr:nth-child(even) { background: var(--row-alt); }
  table.scorecard tbody tr:hover { background: var(--bg-hover); }
  .sc-name { font-weight: 600; color: var(--text); }
  .sc-cat { font-size: 0.7rem; color: var(--text-dim); display: block; }
  .score-bar-wrap { display: inline-flex; align-items: center; gap: 7px; justify-content: flex-end; min-width: 94px; }
  .score-bar-bg { width: 54px; height: 6px; border-radius: 999px; background: var(--grid); overflow: hidden; }
  .score-bar-fg { height: 100%; border-radius: 999px; }

  .tooltip {
    position: fixed; pointer-events: none; z-index: 999; background: var(--tooltip-bg);
    border: 1px solid var(--border); border-radius: 9px; padding: 9px 12px; font-size: 0.76rem;
    box-shadow: 0 10px 28px rgba(0, 0, 0, 0.35); min-width: 215px; max-width: 355px; line-height: 1.4; display: none;
  }
  .tooltip-date { font-weight: 700; margin-bottom: 5px; padding-bottom: 4px; border-bottom: 1px solid var(--border); color: var(--text); }
  .tooltip-row { display: flex; justify-content: space-between; align-items: center; gap: 14px; padding: 1.5px 0; }
  .tooltip-label { display: inline-flex; align-items: center; gap: 6px; color: var(--text-muted); }
  .tooltip-dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; }
  .tooltip-val { font-weight: 600; color: var(--text); }
  .tooltip-guide {
    margin-top: 7px; padding-top: 6px; border-top: 1px solid var(--border);
    display: flex; flex-direction: column; gap: 4px;
  }
  .tooltip-guide.standalone { margin-top: 0; padding-top: 2px; border-top: none; }
  .tooltip-guide-head {
    display: flex; align-items: center; justify-content: space-between; gap: 8px; flex-wrap: wrap;
  }
  .tooltip-guide-lbl {
    font-size: 0.65rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--text-dim);
  }
  .tooltip-orient {
    font-size: 0.67rem; font-weight: 700; padding: 1.5px 7px; border-radius: 999px; white-space: nowrap;
  }
  .tooltip-orient.orient-higher { background: rgba(16, 185, 129, 0.15); color: var(--emerald); }
  .tooltip-orient.orient-lower { background: rgba(245, 158, 11, 0.16); color: var(--amber); }
  .tooltip-orient.orient-mixed { background: rgba(56, 189, 248, 0.15); color: var(--accent); }
  .tooltip-guide-body { font-size: 0.71rem; color: var(--text-muted); line-height: 1.4; }
  .tooltip-guide-body strong { color: var(--text); font-weight: 600; }
  .tooltip-guide-body code { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.68rem; background: var(--grid); padding: 0 3px; border-radius: 3px; color: var(--text); }
  .tooltip-guide-hint { font-size: 0.66rem; color: var(--accent); margin-top: 2px; }

  .modal-panel.guide-panel {
    max-width: 1040px; width: 100%; height: min(88vh, 860px); display: flex; flex-direction: column;
  }
  .guide-toolbar {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 8px;
    padding: 9px 18px; border-bottom: 1px solid var(--border); background: var(--bg-card); flex-shrink: 0;
  }
  .guide-jump-pills { display: flex; flex-wrap: wrap; gap: 4px; }
  .guide-jump-pills .filter-pill { font-size: 0.7rem; padding: 3px 8px; }
  .guide-search-wrap { display: flex; align-items: center; gap: 6px; flex: 0 0 auto; }
  #guideSearch { min-width: 215px; width: 215px; font-size: 0.74rem; padding: 4px 9px; }
  .guide-match-count { font-size: 0.71rem; color: var(--text-dim); white-space: nowrap; }
  .guide-body { flex: 1; overflow-y: auto; padding: 18px 22px 28px; scroll-behavior: smooth; }
  .guide-content { font-size: 0.84rem; color: var(--text-muted); line-height: 1.56; }
  .guide-content h1 { font-size: 1.28rem; color: var(--text); margin: 0 0 8px; letter-spacing: -0.015em; }
  .guide-content h2 { font-size: 1.06rem; color: var(--text); margin: 22px 0 10px; padding-bottom: 6px; border-bottom: 1px solid var(--border); letter-spacing: -0.01em; scroll-margin-top: 10px; }
  .guide-content h3 { font-size: 0.94rem; color: var(--text); margin: 18px 0 8px; scroll-margin-top: 10px; }
  .guide-content p { margin: 0 0 10px; }
  .guide-content ul, .guide-content ol { margin: 0 0 11px 20px; }
  .guide-content li { margin: 0 0 4px; }
  .guide-content ul.guide-sublist { margin: 4px 0 4px 18px; }
  .guide-content strong { color: var(--text); font-weight: 600; }
  .guide-content a { color: var(--accent); text-decoration: none; }
  .guide-content a:hover { text-decoration: underline; }
  .guide-content code {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.76rem;
    background: var(--bg-elev); border: 1px solid var(--border); padding: 1px 4px; border-radius: 4px; color: var(--text);
  }
  .guide-pre {
    background: var(--bg-elev); border: 1px solid var(--border); border-radius: 8px;
    padding: 10px 12px; overflow-x: auto; margin: 0 0 12px;
  }
  .guide-pre code { border: none; padding: 0; background: transparent; }
  .guide-hr { border: none; border-top: 1px solid var(--border); margin: 18px 0; }
  .guide-math {
    background: var(--bg-elev); border: 1px solid var(--border); border-radius: 9px;
    padding: 10px 16px; margin: 8px 0 12px; display: flex; align-items: center; justify-content: center;
    gap: 5px; font-size: 0.94rem; color: var(--text); overflow-x: auto;
  }
  .guide-inline-math { font-family: Georgia, "Times New Roman", serif; color: var(--text); }
  .math-frac { display: inline-flex; flex-direction: column; align-items: center; vertical-align: middle; margin: 0 3px; line-height: 1.15; font-size: 0.88em; }
  .math-num { border-bottom: 1px solid var(--text-muted); padding: 0 5px 2px; }
  .math-den { padding: 2px 5px 0; }
  .guide-chain {
    display: flex; flex-wrap: nowrap; align-items: center; justify-content: space-between; gap: 6px;
    background: var(--bg-elev); border: 1px solid var(--border); border-radius: 10px;
    padding: 12px 10px; margin: 12px 0 14px; overflow-x: auto;
  }
  .guide-chain-branch { display: flex; flex-direction: column; gap: 6px; flex: 1.2 1 0; min-width: 148px; }
  .guide-chain-node {
    display: flex; flex-direction: column; gap: 2px; padding: 7px 9px; border-radius: 8px;
    background: var(--bg-card); border: 1px solid var(--border); border-top: 3px solid var(--slate);
    flex: 1 1 0; min-width: 118px;
  }
  .guide-chain-branch .guide-chain-node { flex: none; min-width: 0; }
  .guide-chain-node.n-fed { border-top-color: var(--accent); }
  .guide-chain-node.n-repo { border-top-color: var(--violet); }
  .guide-chain-node.n-money { border-top-color: var(--emerald); }
  .guide-chain-node.n-global { border-top-color: var(--amber); }
  .guide-chain-node.n-stress { border-top-color: var(--rose); }
  .guide-chain-node.n-risk { border-top-color: var(--cyan); }
  .gc-k { font-size: 0.62rem; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--text-dim); }
  .gc-t { font-size: 0.72rem; font-weight: 600; color: var(--text); line-height: 1.3; }
  .guide-chain-arrow { font-size: 0.95rem; color: var(--text-dim); font-weight: 700; flex-shrink: 0; }
  .guide-alert {
    border-radius: 8px; padding: 10px 13px; margin: 10px 0 13px; border: 1px solid var(--border);
    border-left-width: 4px; background: var(--bg-elev); font-size: 0.8rem;
  }
  .guide-alert.alert-note { border-left-color: var(--accent); }
  .guide-alert.alert-important { border-left-color: var(--violet); }
  .guide-alert.alert-tip { border-left-color: var(--emerald); }
  .guide-alert.alert-warning, .guide-alert.alert-caution { border-left-color: var(--amber); }
  .guide-alert-title { font-size: 0.68rem; font-weight: 700; letter-spacing: 0.06em; color: var(--text); margin-bottom: 3px; }
  .guide-table-wrap { overflow-x: auto; margin: 8px 0 14px; border: 1px solid var(--border); border-radius: 9px; }
  table.guide-table { width: 100%; border-collapse: collapse; font-size: 0.76rem; }
  table.guide-table th {
    background: var(--bg-elev); color: var(--text-dim); font-size: 0.67rem; font-weight: 700;
    text-transform: uppercase; letter-spacing: 0.04em; padding: 7px 9px; border-bottom: 1px solid var(--border);
  }
  table.guide-table td { padding: 7px 9px; border-bottom: 1px solid var(--grid); vertical-align: top; color: var(--text-muted); }
  table.guide-table tbody tr:last-child td { border-bottom: none; }
  table.guide-table tbody tr:nth-child(even) { background: var(--row-alt); }
  .guide-hit { background: rgba(245, 158, 11, 0.16) !important; outline: 1px solid rgba(245, 158, 11, 0.45); border-radius: 4px; }
  .guide-inline-link {
    background: none; border: none; color: var(--accent); cursor: pointer;
    font: inherit; font-weight: 600; text-decoration: underline; padding: 0; margin-left: 6px;
  }
  .guide-inline-link:hover { opacity: 0.82; }

  footer {
    margin-top: 26px; padding-top: 16px; border-top: 1px solid var(--border);
    font-size: 0.76rem; color: var(--text-muted); display: flex; flex-direction: column; gap: 10px;
  }
  .verify-bar {
    background: var(--bg-card); border: 1px solid var(--border); border-radius: 10px;
    padding: 12px 14px; display: flex; flex-wrap: wrap; justify-content: space-between; gap: 10px; align-items: center;
  }
  .source-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(240px, 1fr)); gap: 8px; }
  .source-chip {
    background: var(--bg-elev); border: 1px solid var(--border); border-radius: 8px;
    padding: 7px 10px; font-size: 0.72rem; display: flex; flex-direction: column; gap: 2px;
  }
  .source-chip-top { display: flex; justify-content: space-between; align-items: center; gap: 6px; font-weight: 700; color: var(--text); }
  .source-chip-sub { color: var(--text-dim); font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.67rem; }

  .modal-backdrop {
    position: fixed; inset: 0; z-index: 1000; background: rgba(6, 10, 18, 0.72);
    backdrop-filter: blur(4px); display: none; align-items: center; justify-content: center; padding: 18px;
  }
  .modal-backdrop.open { display: flex; }
  .modal-panel {
    width: 100%; max-width: 560px; background: var(--bg-card); border: 1px solid var(--border);
    border-radius: 14px; box-shadow: 0 24px 60px rgba(0, 0, 0, 0.45); overflow: hidden;
  }
  .modal-head {
    display: flex; align-items: center; justify-content: space-between;
    padding: 15px 18px; border-bottom: 1px solid var(--border); background: var(--bg-elev);
  }
  .modal-title { font-size: 1rem; font-weight: 700; display: flex; align-items: center; gap: 8px; }
  .modal-close {
    background: transparent; border: 1px solid var(--border); color: var(--text-muted);
    width: 28px; height: 28px; border-radius: 7px; cursor: pointer; font-size: 1rem; line-height: 1;
  }
  .modal-close:hover { color: var(--text); background: var(--bg-hover); }
  .modal-body { padding: 16px 18px 18px; display: flex; flex-direction: column; gap: 14px; max-height: 80vh; overflow-y: auto; }
  .refresh-box {
    background: var(--bg-elev); border: 1px solid var(--border); border-radius: 10px;
    padding: 13px 14px; display: flex; flex-direction: column; gap: 10px;
  }
  .refresh-box-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; font-size: 0.84rem; font-weight: 700; }
  .refresh-desc { font-size: 0.77rem; color: var(--text-muted); line-height: 1.45; }
  .field-row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
  .text-input {
    flex: 1; min-width: 180px; background: var(--bg); border: 1px solid var(--border);
    color: var(--text); border-radius: 7px; padding: 7px 10px; font-size: 0.79rem; font-family: inherit;
  }
  .text-input:focus { outline: none; border-color: var(--accent); }
  .check-row { display: flex; align-items: center; gap: 7px; font-size: 0.78rem; color: var(--text-muted); cursor: pointer; }
  .status-log {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.73rem;
    background: var(--bg); border: 1px solid var(--border); border-radius: 8px;
    padding: 9px 11px; color: var(--text-muted); line-height: 1.5; display: none;
  }
  .status-log.visible { display: block; }
  .status-log a { color: var(--accent); text-decoration: none; }
  .action-btn {
    background: var(--accent); color: #fff; border: none; border-radius: 8px; padding: 8px 14px;
    font-size: 0.8rem; font-weight: 600; cursor: pointer; display: inline-flex; align-items: center; gap: 6px; text-decoration: none;
  }
  .action-btn:hover { opacity: 0.9; }
  .action-btn:disabled { opacity: 0.5; cursor: not-allowed; }
  .action-btn.secondary { background: var(--bg-card); color: var(--text); border: 1px solid var(--border); }
  .pat-details summary { font-size: 0.76rem; font-weight: 600; color: var(--accent); cursor: pointer; }
  .pat-details[open] summary { margin-bottom: 8px; }
  .toast {
    position: fixed; right: 20px; bottom: 20px; z-index: 1100; background: var(--bg-card);
    border: 1px solid var(--emerald); color: var(--text); padding: 10px 15px; border-radius: 10px;
    font-size: 0.8rem; font-weight: 600; box-shadow: var(--shadow); display: none;
  }
  .toast.error { border-color: var(--rose); }
  .toast.show { display: block; }
</style>
</head>
<body>
<div class="container">
  <header>
    <div class="brand">
      <h1>Market Liquidity Monitor <span class="badge-live">Live Public Feeds</span></h1>
      <div class="subtitle" id="headerSubtitle">Loading market liquidity dataset...</div>
    </div>
    <div class="controls">
      <div class="btn-group" id="rangeGroup">
        <button data-range="1Y">1Y</button>
        <button data-range="3Y">3Y</button>
        <button data-range="5Y" class="active">5Y</button>
        <button data-range="10Y">10Y</button>
        <button data-range="MAX">MAX</button>
      </div>
      <button class="ctrl-btn" id="themeBtn" title="Toggle Dark/Light Theme">&#9790; Theme</button>
      <button class="ctrl-btn" id="guideOpenBtn" title="Open User Guide &amp; Metric Reference">&#9432; User Guide</button>
      <button class="ctrl-btn primary" id="refreshOpenBtn" title="Refresh liquidity data on demand">
        <span id="refreshBtnIcon">&#8635;</span> Refresh Data
      </button>
    </div>
  </header>

  <nav class="nav-tabs" id="navTabs">
    <button class="nav-tab active" data-view="all">Overview (All)</button>
    <button class="nav-tab" data-view="fed">Fed Balance Sheet &amp; Reserves</button>
    <button class="nav-tab" data-view="repo">Repo &amp; Funding Plumbing</button>
    <button class="nav-tab" data-view="money">Money Supply, Credit &amp; MMFs</button>
    <button class="nav-tab" data-view="global">Global Liquidity &amp; G5 M2</button>
    <button class="nav-tab" data-view="stress">Collateral, Stress &amp; Market Depth</button>
  </nav>

  <!-- 6-Card Headline KPI Strip -->
  <section class="kpi-grid" id="kpiStrip"></section>

  <!-- 5-Pillar Overview Strip -->
  <section class="pillar-strip" id="pillarStrip"></section>

  <!-- OVERVIEW SECTION -->
  <section class="section-block" data-section="all">
    <div id="obsSection" class="obs-panel">
      <div class="section-header">
        <div class="section-title"><span class="section-dot" style="background:var(--emerald)"></span>Key Observations</div>
        <div class="section-sub">Auto-generated cross-layer liquidity synthesis updated on every daily refresh</div>
      </div>
      <div id="obsBanner" class="obs-banner"></div>
      <div id="obsGrid" class="obs-grid"></div>
    </div>

    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--cyan)"></span>Composite Market Liquidity Index &amp; Risk-Asset Overlay</div>
      <div class="section-sub">Strictly causal 5-pillar weighted liquidity score (0–100: higher = more abundant / easing) with publication-lag enforcement</div>
    </div>
    <div class="charts-grid">
      <div class="chart-card wide">
        <div class="chart-head">
          <div>
            <div class="chart-title">Composite Market Liquidity Index (0–100) &amp; 5-Pillar Decomposition</div>
            <div class="chart-meta">Regime bands: 80+ Abundant · 60–79 Ample · 40–59 Neutral · 20–39 Tightening · &lt;20 Scarce Stress</div>
          </div>
          <div class="chart-toggle" id="compModeToggle">
            <button data-val="pillars" class="active">Show Pillars</button>
            <button data-val="overall">Overall Only</button>
          </div>
        </div>
        <div class="legend" id="legComposite"></div>
        <div class="chart-wrap" id="chComposite"></div>
      </div>

      <div class="chart-card wide">
        <div class="chart-head">
          <div>
            <div class="chart-title">Liquidity vs. Risk Assets Overlay <span class="pill pill-neutral" id="corrBadge" style="margin-left:6px">r = —</span></div>
            <div class="chart-meta">Shift liquidity forward to test empirical lead/lag relationships over the active timeframe</div>
          </div>
          <div class="chart-controls">
            <select class="chart-select" id="ovDriverSelect" aria-label="Liquidity Driver">
              <option value="fed_nl">Fed Net Liquidity ($T)</option>
              <option value="g5_m2" selected>Global G5 M2 (USD $T)</option>
              <option value="composite">Composite Score (0–100)</option>
            </select>
            <select class="chart-select" id="ovAssetSelect" aria-label="Risk Asset">
              <option value="spx" selected>S&amp;P 500 (^GSPC)</option>
              <option value="gld">Gold (GLD)</option>
              <option value="btc">Bitcoin (BTC-USD)</option>
            </select>
            <div class="chart-toggle" id="ovLeadToggle" title="Shift liquidity curve forward by N weeks">
              <button data-val="0">0W</button>
              <button data-val="8">+8W</button>
              <button data-val="10" class="active">+10W</button>
              <button data-val="12">+12W</button>
            </div>
          </div>
        </div>
        <div class="legend" id="legOverlay"></div>
        <div class="chart-wrap" id="chOverlay"></div>
      </div>
    </div>

    <div class="table-card">
      <div class="table-toolbar">
        <div>
          <div class="chart-title" id="scorecardTitle">Unified Liquidity Indicator Scorecard</div>
          <div class="chart-meta">Trailing 5Y rolling causal Z-scores oriented so higher = easier / more abundant liquidity</div>
        </div>
        <div class="chart-controls">
          <div class="filter-pills" id="scFilterPills">
            <button class="filter-pill active" data-pillar="all">All</button>
            <button class="filter-pill" data-pillar="fed">Fed</button>
            <button class="filter-pill" data-pillar="repo">Repo</button>
            <button class="filter-pill" data-pillar="money">Money &amp; Credit</button>
            <button class="filter-pill" data-pillar="global">Global</button>
            <button class="filter-pill" data-pillar="stress">Stress &amp; Depth</button>
          </div>
          <input type="search" class="search-input" id="scSearch" placeholder="Filter indicators...">
        </div>
      </div>
      <table class="scorecard">
        <thead>
          <tr>
            <th class="left">Indicator / Source</th>
            <th class="left">Pillar</th>
            <th>As Of</th>
            <th>Latest</th>
            <th>1M Δ</th>
            <th>3M Δ</th>
            <th>Z-Score</th>
            <th>Score (0–100)</th>
            <th class="center">Signal</th>
          </tr>
        </thead>
        <tbody id="scorecardBody"></tbody>
      </table>
    </div>
  </section>

  <!-- PILLAR 1: FED BALANCE SHEET & RESERVES -->
  <section class="section-block" data-section="fed">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--accent)"></span>Layer 1 · Fed Balance Sheet, Net Liquidity &amp; Bank Reserves</div>
      <div class="section-sub">Weekly H.4.1 balance sheet + Daily Treasury DTS cash balance + NY Fed SOMA, ON RRP &amp; SRF backstops</div>
    </div>
    <div class="charts-grid">
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Fed Net Liquidity Decomposition ($T)</div>
            <div class="chart-meta">Net Liquidity = Total Assets (WALCL) − TGA − ON RRP</div>
          </div>
        </div>
        <div class="legend" id="legFedNl"></div>
        <div class="chart-wrap" id="chFedNl"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Ample-to-Scarce Reserve Monitor</div>
            <div class="chart-meta">Bank Reserves ($T) &amp; % Nominal GDP (10% Ample · 9% Watch · 8% Scarce)</div>
          </div>
        </div>
        <div class="legend" id="legFedRes"></div>
        <div class="chart-wrap" id="chFedRes"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">SOMA Portfolio Composition ($T)</div>
            <div class="chart-meta">NY Fed SOMA T-Bills, Coupons/TIPS/FRN, MBS &amp; Agencies</div>
          </div>
        </div>
        <div class="legend" id="legSoma"></div>
        <div class="chart-wrap" id="chSoma"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Daily TGA Cash &amp; Fed Liquidity Backstops ($B)</div>
            <div class="chart-meta">Treasury General Account (left) vs. SRF / Discount Window / CB FX Swaps (right)</div>
          </div>
        </div>
        <div class="legend" id="legTgaBack"></div>
        <div class="chart-wrap" id="chTgaBack"></div>
      </div>
    </div>
  </section>

  <!-- PILLAR 2: REPO & FUNDING PLUMBING -->
  <section class="section-block" data-section="repo">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--violet)"></span>Layer 2 · Repo Markets &amp; Money-Market Plumbing</div>
      <div class="section-sub">NY Fed secured/unsecured reference rates, OFR cleared repo venues, Primary Dealer balance sheets &amp; CP spreads</div>
    </div>
    <div class="charts-grid">
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Overnight Funding Spreads (bps)</div>
            <div class="chart-meta">SOFR − IORB, SOFR − EFFR &amp; SOFR − TGCR (positive = tighter reserves)</div>
          </div>
        </div>
        <div class="legend" id="legSofrSpreads"></div>
        <div class="chart-wrap" id="chSofrSpreads"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">SOFR Tail Dispersion &amp; Volume</div>
            <div class="chart-meta">99th − 1st pct dispersion &amp; 99th − IORB (bps, left) vs. Volume ($T, right)</div>
          </div>
        </div>
        <div class="legend" id="legSofrTail"></div>
        <div class="chart-wrap" id="chSofrTail"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">OFR Cleared Repo Venues (Rates &amp; Volumes)</div>
            <div class="chart-meta">FICC DVP, GCF &amp; Tri-Party overnight venues</div>
          </div>
          <div class="chart-toggle" id="ofrRepoToggle">
            <button data-val="rates" class="active">Spread to IORB</button>
            <button data-val="vols">Volume ($T)</button>
          </div>
        </div>
        <div class="legend" id="legOfrRepo"></div>
        <div class="chart-wrap" id="chOfrRepo"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Dealer Capacity &amp; Commercial Paper Spreads</div>
            <div class="chart-meta">Primary Dealer Net UST &amp; Fails ($B) vs. 3M CP − 3M T-Bill (bps)</div>
          </div>
          <div class="chart-toggle" id="dealerToggle">
            <button data-val="pd" class="active">Primary Dealers</button>
            <button data-val="cp">CP − T-Bill (bps)</button>
          </div>
        </div>
        <div class="legend" id="legDealer"></div>
        <div class="chart-wrap" id="chDealer"></div>
      </div>
    </div>
  </section>

  <!-- PILLAR 3: BROAD MONEY, CREDIT & MMFS -->
  <section class="section-block" data-section="money">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--emerald)"></span>Layer 3 · US Broad Money, Bank Credit &amp; Money Market Funds</div>
      <div class="section-sub">Domestic money creation, H.8 bank lending, quarterly SLOOS credit tightening &amp; OFR MMF cash pool allocation</div>
    </div>
    <div class="charts-grid">
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">US M2 Growth &amp; Velocity</div>
            <div class="chart-meta">M2 YoY % &amp; 3M Annualized % (left) vs. M2 Velocity M2V (right)</div>
          </div>
        </div>
        <div class="legend" id="legUsM2"></div>
        <div class="chart-wrap" id="chUsM2"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Commercial Bank Credit Creation (YoY %)</div>
            <div class="chart-meta">H.8 Bank Credit, Commercial Deposits &amp; C&amp;I Loans</div>
          </div>
        </div>
        <div class="legend" id="legBankCred"></div>
        <div class="chart-wrap" id="chBankCred"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">SLOOS Tightening (Inverted) vs. C&amp;I Loan Growth</div>
            <div class="chart-meta">Leading credit-supply indicator: net % easing standards (left) leads loans (right)</div>
          </div>
        </div>
        <div class="legend" id="legSloos"></div>
        <div class="chart-wrap" id="chSloos"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Money Market Fund Dry Powder ($T)</div>
            <div class="chart-meta">OFR MMF Holdings: Treasuries, Private Repo &amp; Fed ON RRP</div>
          </div>
          <div class="chart-toggle" id="mmfToggle">
            <button data-val="alloc" class="active">OFR Allocation</button>
            <button data-val="tot">Total &amp; Retail</button>
          </div>
        </div>
        <div class="legend" id="legMmf"></div>
        <div class="chart-wrap" id="chMmf"></div>
      </div>
    </div>
  </section>

  <!-- PILLAR 4: GLOBAL LIQUIDITY & G5 M2 -->
  <section class="section-block" data-section="global">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--amber)"></span>Layer 4 · Global Central Banks, G5 Broad Money &amp; Offshore USD</div>
      <div class="section-sub">Live Fed, ECB, BoJ, BoE &amp; PBOC balance sheets/aggregates (USD vs. Constant-FX) + Broad USD &amp; Stablecoin liquidity</div>
    </div>
    <div class="charts-grid">
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">G3/G4 Central Bank Balance Sheets ($T)</div>
            <div class="chart-meta" id="cbMeta">Fed + ECB + BoJ + BoE Reserves (toggle USD vs. Constant-FX)</div>
          </div>
          <div class="chart-toggle" id="cbFxToggle">
            <button data-val="usd" class="active">USD</button>
            <button data-val="cfx">Constant-FX</button>
          </div>
        </div>
        <div class="legend" id="legGlobalCb"></div>
        <div class="chart-wrap" id="chGlobalCb"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Global G5 Broad Money (US, CN, EA, JP, UK)</div>
            <div class="chart-meta">Total USD-translated level ($T, left) vs. YoY % &amp; 3M Ann. (right)</div>
          </div>
        </div>
        <div class="legend" id="legG5M2"></div>
        <div class="chart-wrap" id="chG5M2"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Global G5 M2 YoY Contributions (pp) &amp; China Impulse</div>
            <div class="chart-meta">Stacked YoY percentage-point contributions in USD</div>
          </div>
          <div class="chart-toggle" id="glContribToggle">
            <button data-val="contrib" class="active">Contributions (pp)</button>
            <button data-val="china">China M2 / M1</button>
          </div>
        </div>
        <div class="legend" id="legGlContrib"></div>
        <div class="chart-wrap" id="chGlContrib"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Offshore USD Tightness &amp; 24/7 Stablecoin Supply</div>
            <div class="chart-meta">Broad USD / DXY (left) vs. Global USD Stablecoin Market Cap ($B, right)</div>
          </div>
        </div>
        <div class="legend" id="legUsdStables"></div>
        <div class="chart-wrap" id="chUsdStables"></div>
      </div>
    </div>
  </section>

  <!-- PILLAR 5: COLLATERAL, STRESS & MARKET DEPTH -->
  <section class="section-block" data-section="stress">
    <div class="section-header">
      <div class="section-title"><span class="section-dot" style="background:var(--rose)"></span>Layer 5 · Collateral Multiplier, Systemic Stress &amp; Market Depth</div>
      <div class="section-sub">MOVE bond volatility, OFR 33-variable stress index, NFCI/STLFSI4 conditions, credit spreads &amp; ETF Amihud illiquidity</div>
    </div>
    <div class="charts-grid">
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Collateral Multiplier: MOVE vs. VIX &amp; Term Structure</div>
            <div class="chart-meta">Higher MOVE tightens dealer VaR &amp; haircuts; VIX/VIX3M &gt; 1.0 signals inversion</div>
          </div>
        </div>
        <div class="legend" id="legVol"></div>
        <div class="chart-wrap" id="chVol"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">OFR Financial Stress Index Decomposition</div>
            <div class="chart-meta">33 daily market indicators (0 = normal · positive = above-average stress)</div>
          </div>
          <div class="chart-toggle" id="ofrFsiToggle">
            <button data-val="cat" class="active">By Category (5)</button>
            <button data-val="reg">By Region (3)</button>
          </div>
        </div>
        <div class="legend" id="legOfrFsi"></div>
        <div class="chart-wrap" id="chOfrFsi"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Systemic Financial Conditions (NFCI &amp; STLFSI4)</div>
            <div class="chart-meta">Negative = looser / easier than historical average; positive = tighter / stress</div>
          </div>
          <div class="chart-toggle" id="nfciToggle">
            <button data-val="headline" class="active">Headline</button>
            <button data-val="subs">NFCI Subindices</button>
          </div>
        </div>
        <div class="legend" id="legNfci"></div>
        <div class="chart-wrap" id="chNfci"></div>
      </div>
      <div class="chart-card">
        <div class="chart-head">
          <div>
            <div class="chart-title">Credit Spreads (OAS) &amp; Secondary-Market Depth</div>
            <div class="chart-meta">HY / IG / CCC OAS (%) or 20D Rolling Amihud Illiquidity (SPY, TLT, HYG)</div>
          </div>
          <div class="chart-toggle" id="depthToggle">
            <button data-val="oas" class="active">Credit OAS (%)</button>
            <button data-val="amihud">Amihud Illiq.</button>
            <button data-val="dvol">$ Volume ($B)</button>
          </div>
        </div>
        <div class="legend" id="legDepth"></div>
        <div class="chart-wrap" id="chDepth"></div>
      </div>
    </div>
  </section>

  <footer>
    <div class="verify-bar">
      <div>
        <strong>Data Freshness &amp; Feed Health Audit</strong> — Automated refresh: <strong>Daily Tue–Sat 08:00 HKT</strong> · Weekly Email Digest: <strong>Mon 08:00 HKT</strong>
      </div>
      <div id="footerSummary" style="font-weight:600;color:var(--text)"></div>
    </div>
    <div class="source-grid" id="sourceGrid"></div>
    <div style="font-size:0.72rem;color:var(--text-dim);line-height:1.5;">
      Methodology note: All indicators are scored causally using point-in-time trailing 5-year rolling Z-scores (clipped to ±3σ, mapped to 0–100) with explicit publication-lag offsets (H.4.1 +1d, PD/H.8 +8–9d, M2/G5 +15–30d, GDP/SLOOS +35d). Higher Composite Score indicates more abundant / easing liquidity. 100% keyless public data feeds. Informational research tool — not investment advice.<button type="button" class="guide-inline-link" id="footerGuideBtn">Open Full User Guide</button>
    </div>
  </footer>
</div>

<!-- 4-Way Refresh Modal -->
<div class="modal-backdrop" id="refreshModal" role="dialog" aria-modal="true" aria-labelledby="refreshModalTitle">
  <div class="modal-panel">
    <div class="modal-head">
      <div class="modal-title" id="refreshModalTitle">&#8635; On-Demand Data Refresh</div>
      <button class="modal-close" id="refreshCloseBtn" aria-label="Close">&times;</button>
    </div>
    <div class="modal-body">
      <div style="font-size:0.76rem;color:var(--text-muted)">
        Current snapshot: <strong id="currentDataStamp" style="color:var(--text)">—</strong>
      </div>

      <div class="refresh-box" id="localServerBox" style="display:none;border-color:var(--emerald);">
        <div class="refresh-box-head">
          <span>1. Local Live Server Refresh</span>
          <span class="pill pill-ok">Connected</span>
        </div>
        <div class="refresh-desc">Running via <code>update_dashboard.py --serve</code>. Fetch all live public feeds locally and hot-reload charts in place.</div>
        <div class="field-row">
          <button class="action-btn" id="localRefreshBtn">&#8635; Run Local Live Refresh Now</button>
        </div>
      </div>

      <div class="refresh-box">
        <div class="refresh-box-head">
          <span>Cloud Refresh (GitHub Actions)</span>
          <span class="pill pill-neutral" id="ghRunBadge">Checking...</span>
        </div>
        <div class="refresh-desc">Trigger <code>update.yml</code> in GitHub Actions to pull fresh FRED, NY Fed, Treasury DTS, OFR, ECB/BoJ/BoE/PBOC &amp; Yahoo data, commit updates, and redeploy GitHub Pages.</div>
        <div class="field-row">
          <input type="text" class="text-input" id="refreshReason" placeholder="Optional note (e.g. Post-H.4.1 / Quarter-end repo)">
        </div>
        <label class="check-row">
          <input type="checkbox" id="refreshSendEmail">
          <span>Also email the weekly briefing digest after update</span>
        </label>
        <details class="pat-details" id="patDetails">
          <summary id="patSummary">Configure GitHub Access Token (one-time browser setup)</summary>
          <div class="refresh-desc" style="margin-bottom:8px;">
            Create a Fine-Grained PAT scoped only to <code>market-liquidity-dashboard</code> with <strong>Actions: Read and write</strong>. Stored strictly in this browser's <code>localStorage</code>.
          </div>
          <div class="field-row">
            <input type="password" class="text-input" id="ghPatInput" placeholder="github_pat_...">
            <button class="action-btn secondary" id="savePatBtn">Save</button>
            <button class="action-btn secondary" id="clearPatBtn">Clear</button>
          </div>
        </details>
        <div class="field-row">
          <button class="action-btn" id="triggerGhBtn">&#9889; Trigger Live Refresh Now</button>
          <a class="action-btn secondary" id="openGhActionsLink" href="#" target="_blank" rel="noopener">Open GitHub Actions &#8599;</a>
        </div>
        <div class="status-log" id="refreshStatusLog"></div>
      </div>

      <div class="refresh-box">
        <div class="refresh-box-head">
          <span>Pull Latest Published Data (No Token)</span>
          <span class="pill pill-cool">Zero Setup</span>
        </div>
        <div class="refresh-desc">Fetch the latest committed <code>data/liquidity_data.json</code> directly from GitHub (works even inside an emailed offline HTML copy).</div>
        <div class="field-row">
          <button class="action-btn secondary" id="pullLatestBtn">&#8681; Pull Latest Published Data</button>
        </div>
      </div>
    </div>
  </div>
</div>

<!-- Attached Offline User Guide Modal -->
<div class="modal-backdrop" id="guideModal" role="dialog" aria-modal="true" aria-labelledby="guideModalTitle">
  <div class="modal-panel guide-panel">
    <div class="modal-head">
      <div class="modal-title" id="guideModalTitle">&#9432; Market Liquidity Monitor — User Guide</div>
      <div style="display:flex;align-items:center;gap:8px;">
        <a class="ctrl-btn" id="openGuideGhLink" href="https://github.com/msmwong/market-liquidity-dashboard/blob/main/USER_GUIDE.md" target="_blank" rel="noopener" style="text-decoration:none;padding:5px 10px;font-size:0.74rem;">GitHub MD &#8599;</a>
        <button class="modal-close" id="guideCloseBtn" aria-label="Close User Guide">&times;</button>
      </div>
    </div>
    <div class="guide-toolbar">
      <div class="guide-jump-pills" id="guideJumpPills">
        <button type="button" class="filter-pill" data-target="guide-sec-chain">Chain</button>
        <button type="button" class="filter-pill" data-target="guide-sec-scoring">Scoring &amp; Lags</button>
        <button type="button" class="filter-pill" data-target="guide-sec-layer-1">L1 Fed</button>
        <button type="button" class="filter-pill" data-target="guide-sec-layer-2">L2 Repo</button>
        <button type="button" class="filter-pill" data-target="guide-sec-layer-3">L3 Money</button>
        <button type="button" class="filter-pill" data-target="guide-sec-layer-4">L4 Global</button>
        <button type="button" class="filter-pill" data-target="guide-sec-layer-5">L5 Stress</button>
        <button type="button" class="filter-pill" data-target="guide-sec-overview">Overview</button>
        <button type="button" class="filter-pill" data-target="guide-sec-playbook">Playbook</button>
        <button type="button" class="filter-pill" data-target="guide-sec-cadence">Cadence</button>
      </div>
      <div class="guide-search-wrap">
        <input type="search" class="search-input" id="guideSearch" placeholder="Search SOFR, MOVE, TGA...">
        <span class="guide-match-count" id="guideMatchCount"></span>
      </div>
    </div>
    <div class="guide-body" id="guideBody">
      <div class="guide-content" id="guideContent">__USER_GUIDE_HTML__</div>
    </div>
  </div>
</div>

<div class="tooltip" id="tooltip"></div>
<div class="toast" id="toast"></div>

<script>
let DATA = __LIQUIDITY_DATA_JSON__;

const state = {
  theme: document.documentElement.getAttribute("data-theme") || "dark",
  range: "5Y",
  view: "all",
  compMode: "pillars",
  ovDriver: "g5_m2",
  ovAsset: "spx",
  ovLead: 10,
  ofrRepoMode: "rates",
  dealerMode: "pd",
  mmfMode: "alloc",
  cbFxMode: "usd",
  glContribMode: "contrib",
  ofrFsiMode: "cat",
  nfciMode: "headline",
  depthMode: "oas",
  scPillar: "all",
  scSearch: "",
};

function cssVar(name) {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}
function applyTheme() {
  document.documentElement.setAttribute("data-theme", state.theme);
  try { localStorage.setItem("mkt-liq-theme", state.theme); } catch (_) {}
  const btn = document.getElementById("themeBtn");
  if (btn) btn.innerHTML = state.theme === "dark" ? "&#9788; Light" : "&#9790; Dark";
}
function fmtNum(v, dec = 2, suffix = "") {
  if (v === null || v === undefined || !Number.isFinite(v)) return "—";
  return v.toLocaleString("en-US", { minimumFractionDigits: dec, maximumFractionDigits: dec }) + suffix;
}
function fmtSigned(v, dec = 2, suffix = "") {
  if (v === null || v === undefined || !Number.isFinite(v)) return "—";
  const sign = v > 0 ? "+" : "";
  return sign + v.toLocaleString("en-US", { minimumFractionDigits: dec, maximumFractionDigits: dec }) + suffix;
}
function fmtDateShort(iso) {
  if (!iso || iso.length < 10) return iso || "—";
  const months = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
  const y = iso.slice(0, 4), m = parseInt(iso.slice(5, 7), 10) - 1, d = iso.slice(8, 10);
  return `${d} ${months[m] || ""} ${y}`;
}
function parseDateMs(iso) { return Date.parse(iso + "T00:00:00Z"); }
function pillClass(level) {
  if (level === "ok") return "pill-ok";
  if (level === "cool") return "pill-cool";
  if (level === "warn") return "pill-warn";
  if (level === "orange") return "pill-orange";
  if (level === "alert") return "pill-alert";
  return "pill-neutral";
}
function scoreColor(score) {
  if (score === null || score === undefined) return cssVar("--slate");
  if (score >= 80) return cssVar("--emerald");
  if (score >= 60) return cssVar("--cyan");
  if (score >= 40) return cssVar("--amber");
  if (score >= 20) return cssVar("--orange");
  return cssVar("--rose");
}

function getCutoffMs(rows) {
  if (!rows.length || state.range === "MAX") return -Infinity;
  const last = parseDateMs(rows[rows.length - 1].date);
  const years = { "1Y": 1, "3Y": 3, "5Y": 5, "10Y": 10 }[state.range] || 5;
  return last - years * 365.25 * 86400 * 1000;
}
function filterRows(rows) {
  if (!rows || !rows.length) return [];
  const cut = getCutoffMs(rows);
  return rows.filter(r => parseDateMs(r.date) >= cut);
}

function niceTicks(minVal, maxVal, count = 5) {
  if (!Number.isFinite(minVal) || !Number.isFinite(maxVal)) return [0, 1];
  if (minVal === maxVal) { minVal -= 1; maxVal += 1; }
  const span = maxVal - minVal;
  const rawStep = span / Math.max(1, count - 1);
  const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const norm = rawStep / mag;
  const step = (norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 2.5 ? 2.5 : norm <= 5 ? 5 : 10) * mag;
  const lo = Math.floor(minVal / step) * step;
  const hi = Math.ceil(maxVal / step) * step;
  const ticks = [];
  for (let v = lo; v <= hi + step * 0.25; v += step) {
    ticks.push(Math.abs(v) < 1e-10 ? 0 : Number(v.toFixed(6)));
  }
  return ticks;
}

function computeDomain(rows, keys, opts = {}) {
  if (opts.fixedMin !== undefined && opts.fixedMax !== undefined) {
    return {
      min: opts.fixedMin, max: opts.fixedMax,
      ticks: opts.fixedTicks || niceTicks(opts.fixedMin, opts.fixedMax, opts.tickCount || 5),
    };
  }
  const vals = [];
  for (const r of rows) {
    for (const k of keys) {
      const v = r[k];
      if (v !== null && v !== undefined && Number.isFinite(v)) vals.push(v);
    }
  }
  if (!vals.length) return { min: 0, max: 1, ticks: [0, 0.5, 1] };
  let lo = Math.min(...vals);
  let hi = Math.max(...vals);
  if (opts.includeZero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
  const pad = (hi - lo) * 0.08 || 0.5;
  if (!opts.exactFloor) lo -= pad;
  hi += pad;
  const ticks = niceTicks(lo, hi, opts.tickCount || 5);
  return { min: ticks[0], max: ticks[ticks.length - 1], ticks };
}

const CHART_GUIDE_META = {
  chComposite: {
    sectionId: "guide-sec-scoring", sectionLabel: "Scoring & Lags", tone: "higher",
    orient: "↑ Higher = Easier / More Abundant",
    measures: "5-pillar causal weighted score (Fed 25%, Repo 20%, Money 15%, Global 20%, Stress 20%; 5Y rolling Z mapped to 0–100, 50 = 5Y avg). <strong>80–100</strong> Abundant · <strong>60–79</strong> Ample · <strong>40–59</strong> Neutral · <strong>20–39</strong> Tightening · <strong>&lt;20</strong> Scarce Stress.",
  },
  chOverlay: {
    sectionId: "guide-sec-overview", sectionLabel: "Overview Tools", tone: "higher",
    orient: "↑ Rising Liquidity = Constructive",
    measures: "Pairs selected liquidity driver (with active lead shift) vs. risk asset and live Pearson r. Watch turning points &amp; divergences; level-vs-level r runs high (0.85–0.97) in uptrends — use 1Y/3Y or Composite Score for cyclical sensitivity.",
  },
  chFedNl: {
    sectionId: "guide-sec-layer-1", sectionLabel: "Layer 1 · Fed", tone: "mixed",
    orient: "↑ Net Liq/WALCL = Easier · ↓ TGA/RRP = Drain",
    measures: "Spendable Fed base liquidity (<code>WALCL − TGA − ON RRP</code>). Negative 13W%/YoY% drains reserves; rising TGA or ON RRP absorbs private cash. Near $0 ON RRP, every $1 added to TGA drains bank reserves 1-for-1.",
  },
  chFedRes: {
    sectionId: "guide-sec-layer-1", sectionLabel: "Layer 1 · Fed", tone: "higher",
    orient: "↑ Higher = Easier",
    measures: "Bank Reserves (<code>WRESBAL</code>) as % Nominal GDP — key ample-reserves yardstick: <strong>&ge;10% Ample</strong>, <strong>8–10% Watch</strong>, <strong>&lt;8% Scarce</strong> (chart lines mark 10% &amp; 8%). Tooltip also shows 13W QT/RMP monthly pace (&lt;0 QT, &gt;0 QE/RMP).",
  },
  chSoma: {
    sectionId: "guide-sec-layer-1", sectionLabel: "Layer 1 · Fed", tone: "higher",
    orient: "↑ QE/RMP = Easier · ↓ QT = Tighter",
    measures: "NY Fed SOMA portfolio split into T-Bills, Coupons/TIPS/FRN, MBS/CMBS, and Agencies. Tracks QT balance-sheet runoff vs. T-Bill Reserve Management Purchases (RMPs).",
  },
  chTgaBack: {
    sectionId: "guide-sec-layer-1", sectionLabel: "Layer 1 · Fed", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "Daily Treasury checking account (TGA, left) vs. emergency Fed backstops (<code>max(SRF, WORAL) + Discount Window + FX Swaps</code>, right). Rising TGA drains bank reserves; calm backstops baseline is <strong>&lt;$10–15B</strong>, sudden spikes signal acute funding pressure.",
  },
  chSofrSpreads: {
    sectionId: "guide-sec-layer-2", sectionLabel: "Layer 2 · Repo", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "Overnight reserve-scarcity barometer (<code>SOFR − IORB</code>), secured vs. unsecured (<code>SOFR − EFFR</code>), and cleared vs. tri-party congestion (<code>SOFR − TGCR</code>). Negative/zero = abundant cash; sustained <strong>+5 to +10+ bps</strong> outside quarter-end/tax dates flags tight cash.",
  },
  chSofrTail: {
    sectionId: "guide-sec-layer-2", sectionLabel: "Layer 2 · Repo", tone: "lower",
    orient: "↓ Lower Dispersion = Easier (inv.)",
    measures: "Intraday Treasury repo tail dispersion (<code>99th − 1st pct</code>) &amp; costliest 1% vs. IORB alongside daily volume (~$3T+). Normal dispersion: <strong>10–15 bps</strong>; spikes <strong>&gt;25–30 bps</strong> outside calendar turns flag fragmented funding.",
  },
  chOfrRepo: () => state.ofrRepoMode === "rates" ? {
    sectionId: "guide-sec-layer-2", sectionLabel: "Layer 2 · Repo", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "Cleared repo spreads to IORB across FICC DVP (bilateral/specials), FICC GCF (interdealer), and Tri-Party. Persistent widening in DVP/GCF vs. Tri-Party flags levered-fund or dealer balance-sheet pressure.",
  } : {
    sectionId: "guide-sec-layer-2", sectionLabel: "Layer 2 · Repo", tone: "mixed",
    orient: "⇄ Volume Context (Pair w/ Spreads)",
    measures: "Daily overnight repo turnover across Tri-Party, FICC DVP, and FICC GCF ($T). Rising cleared volume alongside widening spreads confirms heavy levered Treasury financing pressing dealer capacity.",
  },
  chDealer: () => state.dealerMode === "pd" ? {
    sectionId: "guide-sec-layer-2", sectionLabel: "Layer 2 · Repo", tone: "lower",
    orient: "↓ Lower Fails/Congestion = Easier (inv.)",
    measures: "Primary Dealer net UST inventory (<code>PDPOSGST-TOT</code>) and settlement Fails-to-Deliver (<code>PDFTD-USTET</code>, scored inverted). Rising fails signal collateral scarcity/bottlenecks; record dealer inventory limits shock-absorption capacity.",
  } : {
    sectionId: "guide-sec-layer-2", sectionLabel: "Layer 2 · Repo", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "Post-LIBOR short-term bank &amp; corporate funding spread (<code>3M Fin / Non-Fin CP − 3M T-Bill</code>). Calm: <strong>&lt;15–20 bps</strong> (can dip slightly negative); stress: <strong>&gt;40–50 bps</strong>.",
  },
  chUsM2: {
    sectionId: "guide-sec-layer-3", sectionLabel: "Layer 3 · Money", tone: "higher",
    orient: "↑ Higher = Easier",
    measures: "Broad US money supply (<code>M2SL</code>) YoY %, leading 3M annualized pace, and Velocity (<code>GDP / M2</code>). Negative YoY is rare/contractionary; <strong>4–7%</strong> is historically normal expansion.",
  },
  chBankCred: {
    sectionId: "guide-sec-layer-3", sectionLabel: "Layer 3 · Money", tone: "higher",
    orient: "↑ Higher = Easier",
    measures: "Private balance-sheet creation across H.8 Commercial Bank Credit (loans + securities), Bank Deposits, and C&amp;I corporate loans (YoY %). Sustained growth confirms active credit creation; deposit drains constrain lending.",
  },
  chSloos: {
    sectionId: "guide-sec-layer-3", sectionLabel: "Layer 3 · Money", tone: "mixed",
    orient: "↓ Raw SLOOS = Easier (Plotted Inv: ↑ = Easier)",
    measures: "Quarterly Fed Senior Loan Officer Survey plotted inverted (<code>−Net % Tightening</code>) vs. C&amp;I Loan YoY %. Raw SLOOS <strong>&gt;+20%</strong> marks tightening cycles; <strong>&le;0%</strong> removes headwinds. Leads C&amp;I loan growth by <strong>2–4 quarters</strong>.",
  },
  chMmf: () => state.mmfMode === "alloc" ? {
    sectionId: "guide-sec-layer-3", sectionLabel: "Layer 3 · Money", tone: "mixed",
    orient: "⇄ Allocation Mix (Bills/Repo = Active)",
    measures: "Monthly OFR SEC N-MFP MMF holdings across Treasuries, Private Repo, and Fed ON RRP (~$8.5T+ pool). Shows how much cash actively funds T-bills/dealers vs. sitting passively at the Fed.",
  } : {
    sectionId: "guide-sec-layer-3", sectionLabel: "Layer 3 · Money", tone: "mixed",
    orient: "⇄ Cash Dry-Powder Pool",
    measures: "Flow of Funds Total MMF assets (<code>MMMFFAQ027S</code>) and weekly Retail MMFs (<code>WRMFNS</code>). Tracks aggregate short-term cash buffer available to absorb T-bill supply or rotate into risk assets.",
  },
  chGlobalCb: () => state.cbFxMode === "usd" ? {
    sectionId: "guide-sec-layer-4", sectionLabel: "Layer 4 · Global", tone: "higher",
    orient: "↑ Higher YoY = Easier",
    measures: "Combined USD-translated assets of Fed, ECB, BoJ, plus BoE Reserves. Captures global DM QE/QT impulse <em>including</em> FX translation effects on USD-priced risk assets.",
  } : {
    sectionId: "guide-sec-layer-4", sectionLabel: "Layer 4 · Global", tone: "higher",
    orient: "↑ Higher YoY = Easier",
    measures: "Locks EUR/JPY/GBP at 2020-01-03 FX rates to isolate genuine local-currency central bank policy from FX swings.",
  },
  chG5M2: {
    sectionId: "guide-sec-layer-4", sectionLabel: "Layer 4 · Global", tone: "higher",
    orient: "↑ Higher = Easier",
    measures: "USD-translated Global G5 broad money (~$109T: US M2, China M2, Eurozone M3, Japan M2, UK M4) with YoY % (scored) and leading 3M annualized pace (turns 1–2 quarters ahead of YoY).",
  },
  chGlContrib: () => state.glContribMode === "contrib" ? {
    sectionId: "guide-sec-layer-4", sectionLabel: "Layer 4 · Global", tone: "higher",
    orient: "↑ Positive Contrib. = Easier",
    measures: "Exact percentage-point contributions (pp) to Global G5 YoY % (USD) from China, US, Eurozone, Japan, and UK — identifies which region drives global money expansion or drag.",
  } : {
    sectionId: "guide-sec-layer-4", sectionLabel: "Layer 4 · Global", tone: "higher",
    orient: "↑ Rising M1 vs. M2 = Better Transmission",
    measures: "PBOC China M2 &amp; M1 YoY %. Narrowing M1–M2 gap (rising M1) signals improving corporate cash velocity and real-economy credit transmission.",
  },
  chUsdStables: {
    sectionId: "guide-sec-layer-4", sectionLabel: "Layer 4 · Global", tone: "mixed",
    orient: "↓ Broad USD = Easier (inv.) · ↑ Stables = Easier",
    measures: "Broad USD (<code>DTWEXBGS</code>, 6M% scored inv.) &amp; DXY proxy offshore Eurodollar tightness — surging USD tightens global credit. Right axis: 24/7 USD stablecoin market cap (<code>peggedUSD</code>) gauges marginal digital-dollar risk liquidity.",
  },
  chVol: {
    sectionId: "guide-sec-layer-5", sectionLabel: "Layer 5 · Stress", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "MOVE (1M UST vol) is the <strong>collateral multiplier</strong>: <strong>&lt;90</strong> benign · <strong>100–120</strong> elevated repo haircuts/VaR compression · <strong>&gt;120–140</strong> severe Treasury stress. Right axis: <code>VIX/VIX3M</code> <strong>&lt;1.0</strong> contango vs. <strong>&gt;1.0</strong> inversion (forced de-risking).",
  },
  chOfrFsi: () => state.ofrFsiMode === "cat" ? {
    sectionId: "guide-sec-layer-5", sectionLabel: "Layer 5 · Stress", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "33-variable global daily systemic stress (0 = normal) across Credit, Funding, Volatility, Safe Assets &amp; Equity Valuation. <strong>&lt;0</strong> benign · <strong>&gt;0</strong> above-average stress · <strong>&gt;+3 to +5</strong> systemic episode.",
  } : {
    sectionId: "guide-sec-layer-5", sectionLabel: "Layer 5 · Stress", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "Regional split of OFR FSI (0 = normal, <strong>&lt;0</strong> benign, <strong>&gt;0</strong> stressed) across US, Other Advanced Economies, and Emerging Markets — pinpoints where stress originates.",
  },
  chNfci: () => state.nfciMode === "headline" ? {
    sectionId: "guide-sec-layer-5", sectionLabel: "Layer 5 · Stress", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "Chicago Fed NFCI (105 vars) + St. Louis Fed STLFSI4 (18 vars, blended 1 sub-slot in Pillar 5) + cycle-adjusted ANFCI. <strong>0</strong> = historical average · <strong>&lt;0</strong> looser · <strong>&gt;0</strong> tighter financial conditions.",
  } : {
    sectionId: "guide-sec-layer-5", sectionLabel: "Layer 5 · Stress", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "NFCI decomposed into <strong>Leverage</strong>, <strong>Credit</strong>, and <strong>Risk</strong> subindices (0 = average, <strong>&gt;0</strong> tighter) — isolates balance-sheet leverage vs. risk-pricing stress.",
  },
  chDepth: () => state.depthMode === "oas" ? {
    sectionId: "guide-sec-layer-5", sectionLabel: "Layer 5 · Stress", tone: "lower",
    orient: "↓ Lower = Easier (inv.)",
    measures: "Option-adjusted credit spreads over Treasuries (HY scored, IG, CCC distress). Note: 5Y rolling Z-score can flag TIGHTENING on relative widening even near moderate nominal HY spreads (~3.5%).",
  } : state.depthMode === "amihud" ? {
    sectionId: "guide-sec-layer-5", sectionLabel: "Layer 5 · Stress", tone: "lower",
    orient: "↓ Lower Raw = Easier (Score ↑ = Better)",
    measures: "20D rolling Amihud illiquidity (<code>(|R| / $Vol) × 10¹¹</code>) across SPY, TLT, HYG. Higher raw values = thinner order books &amp; worse secondary-market depth.",
  } : {
    sectionId: "guide-sec-layer-5", sectionLabel: "Layer 5 · Stress", tone: "mixed",
    orient: "⇄ Turnover Context (Pair w/ Amihud)",
    measures: "20D avg daily dollar volume ($B) for SPY, TLT, HYG. Healthy volume with low Amihud = deep liquidity; surging volume + spiking Amihud = forced liquidation.",
  },
};
function getChartGuide(containerId) {
  const entry = CHART_GUIDE_META[containerId];
  return typeof entry === "function" ? entry() : (entry || null);
}

const tooltipEl = document.getElementById("tooltip");
function showTooltip(evt, title, items, guide = null, opts = {}) {
  const rowsHtml = (items || []).map(it => `
    <div class="tooltip-row">
      <span class="tooltip-label"><span class="tooltip-dot" style="background:${it.color}"></span>${it.label}</span>
      <span class="tooltip-val">${it.text}</span>
    </div>
  `).join("");
  const guideHtml = guide ? `
    <div class="tooltip-guide${(items && items.length) ? "" : " standalone"}">
      <div class="tooltip-guide-head">
        <span class="tooltip-guide-lbl">Orientation</span>
        <span class="tooltip-orient orient-${guide.tone || "mixed"}">${guide.orient}</span>
      </div>
      <div class="tooltip-guide-lbl" style="margin-top:2px;">What It Measures &amp; Key Thresholds</div>
      <div class="tooltip-guide-body">${guide.measures}</div>
      ${opts.showHint ? `<div class="tooltip-guide-hint">Click &#9432; for full User Guide (${guide.sectionLabel}) &rarr;</div>` : ""}
    </div>
  ` : "";
  tooltipEl.innerHTML = `<div class="tooltip-date">${title}</div>${rowsHtml}${guideHtml}`;
  tooltipEl.style.display = "block";
  const tw = tooltipEl.offsetWidth, th = tooltipEl.offsetHeight;
  let left = evt.clientX + 14, top = evt.clientY - th / 2;
  if (left + tw > window.innerWidth - 10) left = evt.clientX - tw - 14;
  if (left < 10) left = 10;
  if (top < 10) top = 10;
  if (top + th > window.innerHeight - 10) top = window.innerHeight - th - 10;
  tooltipEl.style.left = `${left}px`;
  tooltipEl.style.top = `${top}px`;
}
function hideTooltip() { tooltipEl.style.display = "none"; }

function setLegend(id, items) {
  const el = document.getElementById(id);
  if (!el) return;
  el.innerHTML = items.map(it => {
    const cls = it.kind === "box" ? "swatch box" : it.kind === "dashed" ? "swatch dashed" : "swatch";
    const style = it.kind === "dashed" ? `border-color:${it.color}` : `background:${it.color}`;
    return `<span class="legend-item"><span class="${cls}" style="${style}"></span>${it.label}</span>`;
  }).join("");
}

function drawChart(containerId, config) {
  const el = document.getElementById(containerId);
  if (!el) return;
  const rows = config.alreadyFiltered ? config.rows : filterRows(config.rows || []);
  if (rows.length < 2) {
    el.innerHTML = `<div style="padding:28px;color:var(--text-dim);font-size:0.82rem;">No observations in selected timeframe</div>`;
    return;
  }

  const hasRight = Boolean(config.rightKeys && config.rightKeys.length);
  const width = Math.max(280, el.clientWidth || 560);
  const height = el.clientHeight || 270;
  const pad = { top: 14, right: hasRight ? 54 : 28, bottom: 26, left: 52 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;

  const times = rows.map(r => parseDateMs(r.date));
  const tMin = times[0], tMax = times[times.length - 1];
  const xScale = t => pad.left + ((t - tMin) / Math.max(1, tMax - tMin)) * plotW;

  let leftDom;
  if (config.stackedArea || config.stackedBar) {
    const stackSeries = config.stackedArea || config.stackedBar;
    let lo = 0, hi = 0;
    for (const r of rows) {
      let posSum = 0, negSum = 0;
      for (const s of stackSeries) {
        const v = r[s.key];
        if (v !== null && v !== undefined && Number.isFinite(v)) {
          if (v >= 0) posSum += v; else negSum += v;
        }
      }
      if (posSum > hi) hi = posSum;
      if (negSum < lo) lo = negSum;
    }
    if (config.leftKeys && config.leftKeys.length) {
      for (const r of rows) {
        for (const k of config.leftKeys) {
          const v = r[k];
          if (v !== null && v !== undefined && Number.isFinite(v)) {
            if (v > hi) hi = v; if (v < lo) lo = v;
          }
        }
      }
    }
    const padY = (hi - lo) * 0.08 || 1;
    const ticks = niceTicks(lo < 0 ? lo - padY : (config.exactZeroFloor ? 0 : Math.max(0, lo - padY * 0.2)), hi + padY, 5);
    leftDom = { min: ticks[0], max: ticks[ticks.length - 1], ticks };
  } else {
    leftDom = computeDomain(rows, config.leftKeys || [], config.leftOpts || {});
  }
  const yLeft = v => {
    const clamped = Math.max(leftDom.min, Math.min(leftDom.max, v));
    return pad.top + (1 - (clamped - leftDom.min) / Math.max(1e-9, leftDom.max - leftDom.min)) * plotH;
  };

  let rightDom = null, yRight = null;
  if (hasRight) {
    rightDom = computeDomain(rows, config.rightKeys, config.rightOpts || {});
    yRight = v => {
      const clamped = Math.max(rightDom.min, Math.min(rightDom.max, v));
      return pad.top + (1 - (clamped - rightDom.min) / Math.max(1e-9, rightDom.max - rightDom.min)) * plotH;
    };
  }

  const clipId = `clip-${containerId}`;
  const gridColor = cssVar("--grid");
  const axisColor = cssVar("--axis");
  const textDim = cssVar("--text-dim");
  const recFill = cssVar("--recession");

  const parts = [`<svg viewBox="0 0 ${width} ${height}" xmlns="http://www.w3.org/2000/svg">`];
  parts.push(`<defs><clipPath id="${clipId}"><rect x="${pad.left}" y="${pad.top}" width="${plotW}" height="${plotH}"/></clipPath></defs>`);

  // Regime bands
  if (config.bands && config.bands.length) {
    parts.push(`<g clip-path="url(#${clipId})">`);
    for (const b of config.bands) {
      const y1 = yLeft(b.y1), y2 = yLeft(b.y0);
      parts.push(`<rect x="${pad.left}" y="${y1.toFixed(1)}" width="${plotW}" height="${Math.max(0, y2 - y1).toFixed(1)}" fill="${b.color}"/>`);
    }
    parts.push(`</g>`);
  }

  // NBER Recession shading
  if (config.recessions !== false && DATA.recessions) {
    parts.push(`<g clip-path="url(#${clipId})">`);
    for (const rec of DATA.recessions) {
      const rs = parseDateMs(rec.start), re = parseDateMs(rec.end);
      if (re < tMin || rs > tMax) continue;
      const x1 = Math.max(pad.left, xScale(rs)), x2 = Math.min(pad.left + plotW, xScale(re));
      if (x2 > x1) parts.push(`<rect x="${x1.toFixed(1)}" y="${pad.top}" width="${(x2 - x1).toFixed(1)}" height="${plotH}" fill="${recFill}"/>`);
    }
    parts.push(`</g>`);
  }

  // Horizontal grid & Left Y ticks
  for (const tv of leftDom.ticks) {
    const y = yLeft(tv);
    parts.push(`<line x1="${pad.left}" y1="${y.toFixed(1)}" x2="${pad.left + plotW}" y2="${y.toFixed(1)}" stroke="${gridColor}" stroke-width="1"/>`);
    const lbl = config.leftTickFmt ? config.leftTickFmt(tv) : fmtNum(tv, 1);
    parts.push(`<text x="${pad.left - 7}" y="${(y + 4).toFixed(1)}" text-anchor="end" font-size="10.2" fill="${textDim}">${lbl}</text>`);
  }
  if (hasRight && rightDom) {
    for (const tv of rightDom.ticks) {
      const y = yRight(tv);
      const lbl = config.rightTickFmt ? config.rightTickFmt(tv) : fmtNum(tv, 1);
      parts.push(`<text x="${pad.left + plotW + 7}" y="${(y + 4).toFixed(1)}" text-anchor="start" font-size="10.2" fill="${textDim}">${lbl}</text>`);
    }
  }

  // X ticks
  const tickCount = Math.min(8, Math.max(3, Math.floor(plotW / 95)));
  for (let i = 0; i < tickCount; i++) {
    const idx = Math.round((i / Math.max(1, tickCount - 1)) * (rows.length - 1));
    const x = xScale(times[idx]);
    const iso = rows[idx].date;
    const lbl = state.range === "1Y" ? fmtDateShort(iso).slice(0, 6) : iso.slice(0, 7);
    parts.push(`<line x1="${x.toFixed(1)}" y1="${pad.top + plotH}" x2="${x.toFixed(1)}" y2="${pad.top + plotH + 4}" stroke="${axisColor}" stroke-width="1"/>`);
    parts.push(`<text x="${x.toFixed(1)}" y="${height - 6}" text-anchor="middle" font-size="10.2" fill="${textDim}">${lbl}</text>`);
  }

  parts.push(`<g clip-path="url(#${clipId})">`);

  // Stacked Area
  if (config.stackedArea && config.stackedArea.length) {
    const seriesList = config.stackedArea;
    const cumTop = new Array(rows.length).fill(0);
    for (const s of seriesList) {
      const prev = cumTop.slice();
      const topPts = [], botPts = [];
      for (let i = 0; i < rows.length; i++) {
        const raw = rows[i][s.key];
        const v = (raw !== null && raw !== undefined && Number.isFinite(raw)) ? Math.max(0, raw) : 0;
        cumTop[i] = prev[i] + v;
        const x = xScale(times[i]);
        topPts.push(`${x.toFixed(1)},${yLeft(cumTop[i]).toFixed(1)}`);
        botPts.push(`${x.toFixed(1)},${yLeft(prev[i]).toFixed(1)}`);
      }
      botPts.reverse();
      parts.push(`<polygon points="${topPts.concat(botPts).join(" ")}" fill="${s.color}" opacity="${s.opacity ?? 0.65}"/>`);
    }
  }

  // Stacked Bars (handles positive & negative values around 0)
  if (config.stackedBar && config.stackedBar.length) {
    const step = Math.max(1.5, (plotW / rows.length) * 0.78);
    const barW = Math.min(18, step);
    const y0 = yLeft(0);
    for (let i = 0; i < rows.length; i++) {
      const cx = xScale(times[i]);
      let posBase = 0, negBase = 0;
      for (const s of config.stackedBar) {
        const v = rows[i][s.key];
        if (v === null || v === undefined || !Number.isFinite(v) || v === 0) continue;
        if (v > 0) {
          const yTop = yLeft(posBase + v), yBot = yLeft(posBase);
          parts.push(`<rect x="${(cx - barW / 2).toFixed(1)}" y="${yTop.toFixed(1)}" width="${barW.toFixed(1)}" height="${Math.max(0.6, yBot - yTop).toFixed(1)}" fill="${s.color}" opacity="0.82"/>`);
          posBase += v;
        } else {
          const yTop = yLeft(negBase), yBot = yLeft(negBase + v);
          parts.push(`<rect x="${(cx - barW / 2).toFixed(1)}" y="${yTop.toFixed(1)}" width="${barW.toFixed(1)}" height="${Math.max(0.6, yBot - yTop).toFixed(1)}" fill="${s.color}" opacity="0.82"/>`);
          negBase += v;
        }
      }
    }
    if (leftDom.min < 0 && leftDom.max > 0) {
      parts.push(`<line x1="${pad.left}" y1="${y0.toFixed(1)}" x2="${pad.left + plotW}" y2="${y0.toFixed(1)}" stroke="${axisColor}" stroke-width="1.1"/>`);
    }
  }

  // Single optional area fill
  if (config.areaLine) {
    const al = config.areaLine;
    const yBase = yLeft(al.base ?? 0);
    let dArea = "", segPts = [];
    const flush = () => {
      if (segPts.length >= 2) {
        const f = segPts[0], l = segPts[segPts.length - 1];
        dArea += `M${f[0].toFixed(1)},${yBase.toFixed(1)}` + segPts.map(p => `L${p[0].toFixed(1)},${p[1].toFixed(1)}`).join("") + `L${l[0].toFixed(1)},${yBase.toFixed(1)}Z`;
      }
      segPts = [];
    };
    for (let i = 0; i < rows.length; i++) {
      const v = rows[i][al.key];
      if (v === null || v === undefined || !Number.isFinite(v)) { flush(); continue; }
      segPts.push([xScale(times[i]), yLeft(v)]);
    }
    flush();
    if (dArea) parts.push(`<path d="${dArea}" fill="${al.color}" opacity="${al.opacity || 0.14}"/>`);
  }

  // Reference lines
  for (const ref of (config.refLines || [])) {
    const yFn = ref.axis === "right" && yRight ? yRight : yLeft;
    const y = yFn(ref.value);
    parts.push(`<line x1="${pad.left}" y1="${y.toFixed(1)}" x2="${pad.left + plotW}" y2="${y.toFixed(1)}" stroke="${ref.color}" stroke-width="${ref.width || 1.15}" ${ref.dash ? `stroke-dasharray="${ref.dash}"` : ""}/>`);
    if (ref.label) {
      const halo = cssVar("--bg-card") || "#151f30";
      parts.push(`<text x="${pad.left + plotW - 6}" y="${(y - 3.5).toFixed(1)}" text-anchor="end" font-size="9.5" fill="${ref.color}" stroke="${halo}" stroke-width="3.5" stroke-linejoin="round" paint-order="stroke" font-weight="600">${ref.label}</text>`);
    }
  }

  // Lines (Left & Right)
  const renderLineList = (list, yFn) => {
    for (const line of (list || [])) {
      let dPath = "", started = false;
      for (let i = 0; i < rows.length; i++) {
        const v = rows[i][line.key];
        if (v === null || v === undefined || !Number.isFinite(v)) {
          if (!line.connectNulls) started = false;
          continue;
        }
        const x = xScale(times[i]), y = yFn(v);
        dPath += `${started ? "L" : "M"}${x.toFixed(1)},${y.toFixed(1)}`;
        started = true;
      }
      if (dPath) {
        parts.push(`<path d="${dPath}" fill="none" stroke="${line.color}" stroke-width="${line.width || 2.0}" ${line.dash ? `stroke-dasharray="${line.dash}"` : ""} stroke-linejoin="round" stroke-linecap="round"/>`);
      }
    }
  };
  renderLineList(config.lines, yLeft);
  if (hasRight && yRight) renderLineList(config.rightLines, yRight);

  parts.push(`<line class="xhair" x1="0" y1="${pad.top}" x2="0" y2="${pad.top + plotH}" stroke="${axisColor}" stroke-width="1" stroke-dasharray="3,3" style="display:none"/>`);
  parts.push(`</g>`);
  parts.push(`<rect class="overlay" x="${pad.left}" y="${pad.top}" width="${plotW}" height="${plotH}" fill="transparent" style="cursor:crosshair"/>`);
  parts.push(`</svg>`);
  el.innerHTML = parts.join("");

  const svg = el.querySelector("svg");
  const overlay = svg.querySelector(".overlay");
  const xhair = svg.querySelector(".xhair");
  overlay.addEventListener("mousemove", evt => {
    const rect = svg.getBoundingClientRect();
    const mx = ((evt.clientX - rect.left) / rect.width) * width;
    const ratio = Math.max(0, Math.min(1, (mx - pad.left) / plotW));
    const targetTime = tMin + ratio * (tMax - tMin);
    let lo = 0, hi = times.length - 1;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (times[mid] < targetTime) lo = mid + 1; else hi = mid;
    }
    let idx = lo;
    if (idx > 0 && Math.abs(times[idx - 1] - targetTime) < Math.abs(times[idx] - targetTime)) idx--;
    const cx = xScale(times[idx]);
    xhair.setAttribute("x1", cx.toFixed(1));
    xhair.setAttribute("x2", cx.toFixed(1));
    xhair.style.display = "block";
    showTooltip(evt, fmtDateShort(rows[idx].date), config.tooltip(rows[idx]), getChartGuide(containerId));
  });
  overlay.addEventListener("mouseleave", () => { xhair.style.display = "none"; hideTooltip(); });
}

function pearsonCorr(xs, ys) {
  const pairs = [];
  for (let i = 0; i < xs.length; i++) {
    if (Number.isFinite(xs[i]) && Number.isFinite(ys[i])) pairs.push([xs[i], ys[i]]);
  }
  if (pairs.length < 10) return null;
  const n = pairs.length;
  const mx = pairs.reduce((a, p) => a + p[0], 0) / n;
  const my = pairs.reduce((a, p) => a + p[1], 0) / n;
  let num = 0, dx = 0, dy = 0;
  for (const [x, y] of pairs) {
    const a = x - mx, b = y - my;
    num += a * b; dx += a * a; dy += b * b;
  }
  const den = Math.sqrt(dx * dy);
  return den > 1e-12 ? num / den : null;
}

// ================= HEADER, KPIS, PILLARS & SCORECARD =================

function renderHeaderAndKpis() {
  const m = DATA.meta || {}, c = DATA.composite || {}, k = DATA.kpis || {};
  const reg = c.overall_regime || { label: "N/A", level: "neutral", color: "#94a3b8" };
  document.getElementById("headerSubtitle").textContent =
    `5-Layer Institutional Liquidity Framework · As of ${m.as_of_date || "—"} · Refreshed ${m.generated_at_hkt || "—"} · ${m.indicator_count || 0} Scored Indicators`;

  const impColor = c.impulse_label === "Expanding" ? "pill-ok" : c.impulse_label === "Draining" ? "pill-alert" : "pill-neutral";
  const resPill = k.res_gdp_pct >= 10 ? ["AMPLE", "pill-ok"] : k.res_gdp_pct >= 9 ? ["WATCH", "pill-warn"] : ["SCARCE", "pill-alert"];
  const sofrPill = k.sofr_iorb_bps <= 0 ? ["LOOSE", "pill-ok"] : k.sofr_iorb_bps <= 5 ? ["NORMAL", "pill-cool"] : ["TIGHT", "pill-alert"];

  const cards = [
    {
      label: "Liquidity Score", date: m.as_of_date,
      val: `${fmtNum(c.overall_score, 1)}<span style="font-size:0.9rem;color:var(--text-dim)"> /100</span>`,
      color: reg.color,
      sub: `<span class="pill ${pillClass(reg.level)}">${reg.label}</span> <span class="pill ${impColor}">13W ${fmtSigned(c.impulse_13w, 1)}</span>`,
      meter: c.overall_score,
    },
    {
      label: "Fed Net Liquidity", date: k.fed_netliq_date,
      val: `$${fmtNum(k.fed_netliq_t, 2)}T`,
      sub: `4W: <strong>${fmtSigned(k.fed_netliq_4w_b, 0, "B")}</strong> · 13W: ${fmtSigned(k.fed_netliq_13w_b, 0, "B")}`,
    },
    {
      label: "Reserves % GDP", date: k.res_date,
      val: `${fmtNum(k.res_gdp_pct, 2)}%`,
      sub: `<span class="pill ${resPill[1]}">${resPill[0]}</span> · $${fmtNum(k.res_t, 2)}T bal`,
    },
    {
      label: "SOFR − IORB", date: k.sofr_date,
      val: `${fmtSigned(k.sofr_iorb_bps, 1)} bps`,
      sub: `<span class="pill ${sofrPill[1]}">${sofrPill[0]}</span> · 99th: ${fmtSigned(k.sofr_p99_iorb_bps, 1)} bps`,
    },
    {
      label: "Global G5 M2 YoY", date: k.g5_date,
      val: `${fmtSigned(k.g5_m2_yoy, 2)}%`,
      sub: `Total USD: <strong>$${fmtNum(k.g5_m2_t, 1)}T</strong>`,
    },
    {
      label: "MOVE / OFR FSI", date: k.move_date,
      val: `${fmtNum(k.move, 1)} <span style="font-size:1rem;color:var(--text-dim)">/ ${fmtSigned(k.ofr_fsi, 2)}</span>`,
      sub: `Bond vol · OFR (${k.ofr_date || "—"})`,
    },
  ];
  document.getElementById("kpiStrip").innerHTML = cards.map(cd => `
    <div class="kpi-card">
      <div class="kpi-top"><span class="kpi-label">${cd.label}</span><span class="kpi-date">${cd.date || "—"}</span></div>
      <div class="kpi-value" style="${cd.color ? `color:${cd.color}` : ""}">${cd.val}</div>
      <div class="kpi-sub">${cd.sub}</div>
      ${cd.meter !== undefined ? `<div class="meter-track"><div class="meter-fill" style="width:${Math.max(0, Math.min(100, cd.meter))}%;background:${cd.color}"></div></div>` : ""}
    </div>
  `).join("");

  const pStrip = document.getElementById("pillarStrip");
  const pOrder = ["fed", "repo", "money", "global", "stress"];
  pStrip.innerHTML = pOrder.map(pk => {
    const p = (c.pillars || {})[pk] || {};
    const pr = p.regime || { label: "N/A", level: "neutral", color: "#94a3b8" };
    return `
      <div class="pillar-mini" data-jump="${pk}" style="border-top:3px solid ${pr.color}">
        <div class="pillar-mini-top"><span>${p.label || pk}</span><span>${p.weight || 0}% wt</span></div>
        <div class="pillar-mini-val">
          <span style="color:${pr.color}">${fmtNum(p.score, 1)}</span>
          <span class="pill ${pillClass(pr.level)}">${pr.label.split(" / ")[0]}</span>
        </div>
        <div class="meter-track"><div class="meter-fill" style="width:${Math.max(0, Math.min(100, p.score || 0))}%;background:${pr.color}"></div></div>
      </div>
    `;
  }).join("");
  pStrip.querySelectorAll(".pillar-mini").forEach(el => {
    el.addEventListener("click", () => {
      state.view = el.dataset.jump;
      document.querySelectorAll("#navTabs .nav-tab").forEach(b => b.classList.toggle("active", b.dataset.view === state.view));
      applyViewFilter();
      renderAllCharts();
      window.scrollTo({ top: 0, behavior: "smooth" });
    });
  });
}

function renderScorecard() {
  const rows = DATA.scorecard || [];
  document.getElementById("scorecardTitle").textContent = `Unified ${rows.length}-Indicator Market Liquidity Scorecard`;
  const q = (state.scSearch || "").trim().toLowerCase();
  const filtered = rows.filter(r => {
    if (state.scPillar !== "all" && r.pillar_key !== state.scPillar) return false;
    if (q && !(`${r.label} ${r.pillar} ${r.source} ${r.detail}`.toLowerCase().includes(q))) return false;
    return true;
  });
  const pCls = k => `pill-${k}`;
  document.getElementById("scorecardBody").innerHTML = filtered.map(r => {
    const col = scoreColor(r.score);
    return `
      <tr>
        <td class="left"><span class="sc-name">${r.label}</span><span class="sc-cat">${r.detail}</span></td>
        <td class="left"><span class="pill ${pCls(r.pillar_key)}">${r.pillar}</span><span class="sc-cat" style="margin-top:2px">${r.source}</span></td>
        <td style="color:var(--text-dim);font-size:0.75rem;white-space:nowrap">${r.date || "—"}</td>
        <td style="font-weight:700;white-space:nowrap">${r.display_val}</td>
        <td style="color:var(--text-muted);white-space:nowrap">${r.delta_1m}</td>
        <td style="color:var(--text-muted);white-space:nowrap">${r.delta_3m}</td>
        <td style="font-weight:600;white-space:nowrap">${fmtSigned(r.z_score, 2)}σ</td>
        <td>
          <div class="score-bar-wrap">
            <div class="score-bar-bg"><div class="score-bar-fg" style="width:${Math.max(0, Math.min(100, r.score || 0))}%;background:${col}"></div></div>
            <strong style="min-width:30px">${fmtNum(r.score, 0)}</strong>
          </div>
        </td>
        <td class="center"><span class="pill ${pillClass(r.signal.level)}">${r.signal.label}</span></td>
      </tr>
    `;
  }).join("") || `<tr><td colspan="9" class="center" style="padding:18px;color:var(--text-dim)">No indicators match filter.</td></tr>`;
}

// ================= CHARTS RENDERING =================

function renderAllCharts() {
  const S = DATA.series || {};
  const C = {
    accent: cssVar("--accent"), blue: cssVar("--blue"), cyan: cssVar("--cyan"),
    emerald: cssVar("--emerald"), amber: cssVar("--amber"), rose: cssVar("--rose"),
    violet: cssVar("--violet"), orange: cssVar("--orange"), indigo: cssVar("--indigo"), slate: cssVar("--slate"),
  };

  // ---- OVERVIEW: Composite Index ----
  const compLines = [{ key: "overall", label: "Composite Liquidity", color: cssVar("--text"), width: 2.6 }];
  if (state.compMode === "pillars") {
    compLines.push(
      { key: "fed", label: "Fed Balance Sheet (25%)", color: C.accent, width: 1.45 },
      { key: "repo", label: "Repo & Plumbing (20%)", color: C.violet, width: 1.45 },
      { key: "money", label: "Money & Credit (15%)", color: C.emerald, width: 1.45 },
      { key: "global", label: "Global Liquidity (20%)", color: C.amber, width: 1.45 },
      { key: "stress", label: "Stress & Depth (20%)", color: C.rose, width: 1.45 },
    );
  }
  setLegend("legComposite", compLines);
  drawChart("chComposite", {
    rows: S.composite, leftKeys: ["overall", "fed", "repo", "money", "global", "stress"],
    leftOpts: { fixedMin: 0, fixedMax: 100, fixedTicks: [0, 20, 40, 60, 80, 100] },
    leftTickFmt: v => `${v}`,
    bands: [
      { y0: 80, y1: 100, color: "rgba(16,185,129,0.06)" },
      { y0: 60, y1: 80, color: "rgba(34,211,238,0.05)" },
      { y0: 20, y1: 40, color: "rgba(251,146,60,0.05)" },
      { y0: 0, y1: 20, color: "rgba(244,63,94,0.08)" },
    ],
    refLines: [
      { value: 80, color: C.emerald, dash: "4,4", width: 0.9, label: "Abundant" },
      { value: 60, color: C.cyan, dash: "4,4", width: 0.9, label: "Ample" },
      { value: 40, color: C.amber, dash: "4,4", width: 0.9, label: "Neutral" },
      { value: 20, color: C.rose, dash: "4,4", width: 0.9, label: "Scarce" },
    ],
    lines: compLines,
    tooltip: r => compLines.map(l => ({ label: l.label, color: l.color, text: fmtNum(r[l.key], 1) })),
  });

  // ---- OVERVIEW: Liquidity vs Risk Asset Overlay (Lead/Lag) ----
  const ovAll = S.overlay || [];
  const shiftW = state.ovLead || 0;
  const ovShifted = ovAll.map((r, i) => ({
    date: r.date,
    driver: i >= shiftW ? ovAll[i - shiftW][state.ovDriver] : null,
    asset: r[state.ovAsset],
  }));
  const ovFilt = filterRows(ovShifted);
  const rVal = pearsonCorr(ovFilt.map(r => r.driver), ovFilt.map(r => r.asset));
  const corrEl = document.getElementById("corrBadge");
  if (corrEl) {
    corrEl.textContent = rVal !== null ? `r = ${fmtSigned(rVal, 2)} (${shiftW ? "+" + shiftW + "W lead" : "concurrent"})` : "r = —";
    corrEl.className = `pill ${rVal !== null && Math.abs(rVal) >= 0.5 ? "pill-ok" : "pill-neutral"}`;
  }
  const drvLabels = { fed_nl: "Fed Net Liquidity ($T)", g5_m2: "Global G5 M2 ($T)", composite: "Composite Score" };
  const astLabels = { spx: "S&P 500", gld: "Gold (GLD $)", btc: "Bitcoin ($)" };
  const drvLbl = drvLabels[state.ovDriver] + (shiftW ? ` (led +${shiftW}W)` : "");
  const astLbl = astLabels[state.ovAsset];
  setLegend("legOverlay", [
    { label: drvLbl, color: C.cyan },
    { label: astLbl + " (Right)", color: C.amber },
  ]);
  drawChart("chOverlay", {
    rows: ovFilt, alreadyFiltered: true,
    leftKeys: ["driver"], rightKeys: ["asset"],
    leftTickFmt: v => state.ovDriver === "composite" ? fmtNum(v, 0) : `$${fmtNum(v, 1)}T`,
    rightTickFmt: v => v >= 1000 ? `${fmtNum(v / 1000, 1)}k` : fmtNum(v, 0),
    lines: [{ key: "driver", color: C.cyan, width: 2.2 }],
    rightLines: [{ key: "asset", color: C.amber, width: 2.0 }],
    tooltip: r => [
      { label: drvLbl, color: C.cyan, text: state.ovDriver === "composite" ? fmtNum(r.driver, 1) : `$${fmtNum(r.driver, 2)}T` },
      { label: astLbl, color: C.amber, text: state.ovAsset === "spx" ? fmtNum(r.asset, 1) : `$${fmtNum(r.asset, state.ovAsset === "btc" ? 0 : 2)}` },
    ],
  });

  // ---- LAYER 1: FED ----
  setLegend("legFedNl", [
    { label: "Fed Net Liquidity", color: C.emerald },
    { label: "Total Assets (WALCL)", color: C.accent },
    { label: "TGA", color: C.amber, kind: "dashed" },
    { label: "ON RRP", color: C.violet, kind: "dashed" },
  ]);
  drawChart("chFedNl", {
    rows: S.fed, leftKeys: ["walcl", "netliq", "tga", "rrp"],
    leftTickFmt: v => `$${fmtNum(v, 1)}T`,
    areaLine: { key: "netliq", color: C.emerald, opacity: 0.12, base: 0 },
    lines: [
      { key: "walcl", color: C.accent, width: 2.0 },
      { key: "netliq", color: C.emerald, width: 2.3 },
      { key: "tga", color: C.amber, width: 1.5, dash: "4,3" },
      { key: "rrp", color: C.violet, width: 1.5, dash: "4,3" },
    ],
    tooltip: r => [
      { label: "Net Liquidity", color: C.emerald, text: `$${fmtNum(r.netliq, 2)}T` },
      { label: "WALCL Total Assets", color: C.accent, text: `$${fmtNum(r.walcl, 2)}T` },
      { label: "TGA", color: C.amber, text: `$${fmtNum((r.tga || 0) * 1000, 0)}B` },
      { label: "ON RRP", color: C.violet, text: `$${fmtNum((r.rrp || 0) * 1000, 1)}B` },
    ],
  });

  setLegend("legFedRes", [
    { label: "Bank Reserves ($T)", color: C.cyan },
    { label: "Reserves % GDP (Right)", color: C.amber },
  ]);
  drawChart("chFedRes", {
    rows: S.fed, leftKeys: ["wresbal"], rightKeys: ["res_gdp"],
    leftTickFmt: v => `$${fmtNum(v, 1)}T`, rightTickFmt: v => `${fmtNum(v, 0)}%`,
    refLines: [
      { value: 10, axis: "right", color: C.emerald, dash: "3,3", width: 0.9, label: "10% Ample" },
      { value: 8, axis: "right", color: C.rose, dash: "3,3", width: 0.9, label: "8% Scarce" },
    ],
    lines: [{ key: "wresbal", color: C.cyan, width: 2.0 }],
    rightLines: [{ key: "res_gdp", color: C.amber, width: 2.2 }],
    tooltip: r => [
      { label: "Bank Reserves", color: C.cyan, text: `$${fmtNum(r.wresbal, 2)}T` },
      { label: "Reserves % GDP", color: C.amber, text: `${fmtNum(r.res_gdp, 2)}%` },
      { label: "13W QT/RMP Pace", color: C.slate, text: `${fmtSigned(r.qt_pace_b, 1)}B/mo` },
    ],
  });

  const somaSeries = [
    { key: "bills", label: "T-Bills", color: C.cyan, opacity: 0.78 },
    { key: "coupons", label: "Notes/Bonds/TIPS/FRN", color: C.blue, opacity: 0.72 },
    { key: "mbs", label: "MBS / CMBS", color: C.violet, opacity: 0.72 },
    { key: "agencies", label: "Agencies", color: C.amber, opacity: 0.75 },
  ];
  setLegend("legSoma", somaSeries.map(s => ({ label: s.label, color: s.color, kind: "box" })));
  drawChart("chSoma", {
    rows: S.soma, exactZeroFloor: true,
    stackedArea: somaSeries, leftTickFmt: v => `$${fmtNum(v, 1)}T`,
    tooltip: r => [
      { label: "Total SOMA", color: cssVar("--text"), text: `$${fmtNum(r.total, 2)}T` },
      { label: "T-Bills", color: C.cyan, text: `$${fmtNum(r.bills, 2)}T` },
      { label: "Coupons/TIPS", color: C.blue, text: `$${fmtNum(r.coupons, 2)}T` },
      { label: "MBS", color: C.violet, text: `$${fmtNum(r.mbs, 2)}T` },
    ],
  });

  setLegend("legTgaBack", [
    { label: "Daily TGA ($B)", color: C.amber },
    { label: "Fed Backstops Wkly ($B, R)", color: C.rose },
    { label: "Daily SRF Accepted ($B, R)", color: C.cyan, kind: "dashed" },
  ]);
  // Merge daily TGA with weekly backstops for clean alignment
  const backMap = new Map((S.fed || []).map(r => [r.date, r.backstop_b]));
  const tgaMerged = (S.tga_daily || []).map(r => ({ ...r, backstop_b: backMap.has(r.date) ? backMap.get(r.date) : null }));
  drawChart("chTgaBack", {
    rows: tgaMerged, leftKeys: ["tga_b"], rightKeys: ["backstop_b", "srf_b"],
    leftTickFmt: v => `$${fmtNum(v, 0)}B`, rightTickFmt: v => `$${fmtNum(v, 0)}B`,
    areaLine: { key: "tga_b", color: C.amber, opacity: 0.14, base: 0 },
    lines: [{ key: "tga_b", color: C.amber, width: 1.9 }],
    rightLines: [
      { key: "backstop_b", color: C.rose, width: 1.7, connectNulls: true },
      { key: "srf_b", color: C.cyan, width: 1.2, dash: "3,2" },
    ],
    tooltip: r => [
      { label: "Daily TGA", color: C.amber, text: `$${fmtNum(r.tga_b, 0)}B` },
      { label: "Daily SRF", color: C.cyan, text: `$${fmtNum(r.srf_b, 2)}B` },
      { label: "Backstops (SRF+DW+FX)", color: C.rose, text: r.backstop_b !== null ? `$${fmtNum(r.backstop_b, 1)}B` : "Weekly" },
    ],
  });

  // ---- LAYER 2: REPO ----
  setLegend("legSofrSpreads", [
    { label: "SOFR − IORB", color: C.violet },
    { label: "SOFR − EFFR", color: C.cyan },
    { label: "SOFR − TGCR", color: C.amber, kind: "dashed" },
  ]);
  drawChart("chSofrSpreads", {
    rows: S.sofr_daily, leftKeys: ["sofr_iorb", "sofr_effr", "sofr_tgcr"],
    leftOpts: { includeZero: true }, leftTickFmt: v => `${fmtNum(v, 0)}`,
    refLines: [
      { value: 0, color: cssVar("--axis"), width: 1.0 },
      { value: 10, color: C.rose, dash: "3,3", width: 0.9, label: "+10 bps stress" },
    ],
    lines: [
      { key: "sofr_iorb", color: C.violet, width: 1.8 },
      { key: "sofr_effr", color: C.cyan, width: 1.3 },
      { key: "sofr_tgcr", color: C.amber, width: 1.2, dash: "3,2" },
    ],
    tooltip: r => [
      { label: "SOFR − IORB", color: C.violet, text: `${fmtSigned(r.sofr_iorb, 1)} bps` },
      { label: "SOFR − EFFR", color: C.cyan, text: `${fmtSigned(r.sofr_effr, 1)} bps` },
      { label: "SOFR − TGCR", color: C.amber, text: `${fmtSigned(r.sofr_tgcr, 1)} bps` },
      { label: "SOFR / IORB", color: C.slate, text: `${fmtNum(r.sofr, 2)}% / ${fmtNum(r.iorb, 2)}%` },
    ],
  });

  setLegend("legSofrTail", [
    { label: "99th − 1st Pct (bps)", color: C.rose },
    { label: "99th − IORB (bps)", color: C.orange },
    { label: "SOFR Volume ($T, R)", color: C.accent },
  ]);
  drawChart("chSofrTail", {
    rows: S.sofr_daily, leftKeys: ["p99_p1", "p99_iorb"], rightKeys: ["vol_t"],
    leftTickFmt: v => `${fmtNum(v, 0)}`, rightTickFmt: v => `$${fmtNum(v, 1)}T`,
    lines: [
      { key: "p99_p1", color: C.rose, width: 1.7 },
      { key: "p99_iorb", color: C.orange, width: 1.4 },
    ],
    rightLines: [{ key: "vol_t", color: C.accent, width: 1.5 }],
    tooltip: r => [
      { label: "99th − 1st Pct", color: C.rose, text: `${fmtNum(r.p99_p1, 1)} bps` },
      { label: "99th − IORB", color: C.orange, text: `${fmtSigned(r.p99_iorb, 1)} bps` },
      { label: "Daily SOFR Vol", color: C.accent, text: `$${fmtNum(r.vol_t, 2)}T` },
    ],
  });

  if (state.ofrRepoMode === "rates") {
    setLegend("legOfrRepo", [
      { label: "DVP − IORB (bps)", color: C.cyan },
      { label: "GCF − IORB (bps)", color: C.amber },
      { label: "Tri-Party − IORB (bps)", color: C.emerald },
    ]);
    drawChart("chOfrRepo", {
      rows: S.sofr_daily, leftKeys: ["dvp_iorb", "gcf_iorb", "tri_iorb"],
      leftOpts: { includeZero: true }, leftTickFmt: v => `${fmtNum(v, 0)}`,
      refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
      lines: [
        { key: "dvp_iorb", color: C.cyan, width: 1.6 },
        { key: "gcf_iorb", color: C.amber, width: 1.6 },
        { key: "tri_iorb", color: C.emerald, width: 1.4 },
      ],
      tooltip: r => [
        { label: "DVP − IORB", color: C.cyan, text: `${fmtSigned(r.dvp_iorb, 1)} bps` },
        { label: "GCF − IORB", color: C.amber, text: `${fmtSigned(r.gcf_iorb, 1)} bps` },
        { label: "Tri-Party − IORB", color: C.emerald, text: `${fmtSigned(r.tri_iorb, 1)} bps` },
      ],
    });
  } else {
    const repoVolSeries = [
      { key: "tri_vol_t", label: "Tri-Party ($T)", color: C.emerald, opacity: 0.72 },
      { key: "dvp_vol_t", label: "FICC DVP ($T)", color: C.cyan, opacity: 0.75 },
      { key: "gcf_vol_t", label: "FICC GCF ($T)", color: C.amber, opacity: 0.8 },
    ];
    setLegend("legOfrRepo", repoVolSeries.map(s => ({ label: s.label, color: s.color, kind: "box" })));
    drawChart("chOfrRepo", {
      rows: S.sofr_daily, exactZeroFloor: true,
      stackedArea: repoVolSeries, leftTickFmt: v => `$${fmtNum(v, 1)}T`,
      tooltip: r => [
        { label: "FICC DVP Vol", color: C.cyan, text: `$${fmtNum(r.dvp_vol_t, 2)}T` },
        { label: "FICC GCF Vol", color: C.amber, text: `$${fmtNum(r.gcf_vol_t, 2)}T` },
        { label: "Tri-Party Vol", color: C.emerald, text: `$${fmtNum(r.tri_vol_t, 2)}T` },
      ],
    });
  }

  if (state.dealerMode === "pd") {
    setLegend("legDealer", [
      { label: "PD Net UST Position ($B)", color: C.cyan },
      { label: "UST Fails-to-Deliver ($B, R)", color: C.rose },
    ]);
    drawChart("chDealer", {
      rows: S.repo_weekly, leftKeys: ["pd_pos_b"], rightKeys: ["pd_fails_b"],
      leftTickFmt: v => `$${fmtNum(v, 0)}B`, rightTickFmt: v => `$${fmtNum(v, 0)}B`,
      lines: [{ key: "pd_pos_b", color: C.cyan, width: 2.0 }],
      rightLines: [{ key: "pd_fails_b", color: C.rose, width: 1.7 }],
      tooltip: r => [
        { label: "Net UST Inventory", color: C.cyan, text: `$${fmtNum(r.pd_pos_b, 1)}B` },
        { label: "Fails-to-Deliver", color: C.rose, text: `$${fmtNum(r.pd_fails_b, 1)}B` },
        { label: "PD Repo Financing", color: C.slate, text: `$${fmtNum(r.pd_repo_b, 0)}B` },
      ],
    });
  } else {
    setLegend("legDealer", [
      { label: "3M Fin CP − T-Bill (bps)", color: C.rose },
      { label: "3M Non-Fin CP − T-Bill (bps)", color: C.amber },
    ]);
    drawChart("chDealer", {
      rows: S.repo_weekly, leftKeys: ["cp_fin_tbill", "cp_nf_tbill"],
      leftOpts: { includeZero: true }, leftTickFmt: v => `${fmtNum(v, 0)}`,
      refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
      lines: [
        { key: "cp_fin_tbill", color: C.rose, width: 2.0 },
        { key: "cp_nf_tbill", color: C.amber, width: 1.6 },
      ],
      tooltip: r => [
        { label: "3M Fin CP − T-Bill", color: C.rose, text: `${fmtSigned(r.cp_fin_tbill, 1)} bps` },
        { label: "3M Non-Fin CP − T-Bill", color: C.amber, text: `${fmtSigned(r.cp_nf_tbill, 1)} bps` },
      ],
    });
  }

  // ---- LAYER 3: MONEY & CREDIT ----
  setLegend("legUsM2", [
    { label: "M2 YoY %", color: C.emerald },
    { label: "M2 3M Ann. %", color: C.cyan, kind: "dashed" },
    { label: "M2 Velocity (R)", color: C.amber },
  ]);
  drawChart("chUsM2", {
    rows: S.money, leftKeys: ["m2_yoy", "m2_3m_ann"], rightKeys: ["m2v"],
    leftOpts: { includeZero: true }, leftTickFmt: v => `${fmtNum(v, 0)}%`, rightTickFmt: v => fmtNum(v, 2),
    refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
    lines: [
      { key: "m2_yoy", color: C.emerald, width: 2.2 },
      { key: "m2_3m_ann", color: C.cyan, width: 1.5, dash: "4,3" },
    ],
    rightLines: [{ key: "m2v", color: C.amber, width: 1.8 }],
    tooltip: r => [
      { label: "M2 Level", color: cssVar("--text"), text: `$${fmtNum(r.m2_t, 2)}T` },
      { label: "M2 YoY", color: C.emerald, text: `${fmtSigned(r.m2_yoy, 2)}%` },
      { label: "M2 3M Ann.", color: C.cyan, text: `${fmtSigned(r.m2_3m_ann, 2)}%` },
      { label: "M2 Velocity", color: C.amber, text: fmtNum(r.m2v, 2) },
    ],
  });

  setLegend("legBankCred", [
    { label: "Bank Credit YoY %", color: C.accent },
    { label: "Deposits YoY %", color: C.emerald },
    { label: "C&I Loans YoY %", color: C.amber },
  ]);
  drawChart("chBankCred", {
    rows: S.money, leftKeys: ["bkcr_yoy", "deps_yoy", "ci_yoy"],
    leftOpts: { includeZero: true }, leftTickFmt: v => `${fmtNum(v, 0)}%`,
    refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
    lines: [
      { key: "bkcr_yoy", color: C.accent, width: 2.1 },
      { key: "deps_yoy", color: C.emerald, width: 1.7 },
      { key: "ci_yoy", color: C.amber, width: 1.8 },
    ],
    tooltip: r => [
      { label: "Bank Credit YoY", color: C.accent, text: `${fmtSigned(r.bkcr_yoy, 2)}% ($${fmtNum(r.bkcr_t, 2)}T)` },
      { label: "Deposits YoY", color: C.emerald, text: `${fmtSigned(r.deps_yoy, 2)}% ($${fmtNum(r.deps_t, 2)}T)` },
      { label: "C&I Loans YoY", color: C.amber, text: `${fmtSigned(r.ci_yoy, 2)}% ($${fmtNum(r.ci_t, 2)}T)` },
    ],
  });

  setLegend("legSloos", [
    { label: "SLOOS Net % Easing (inv.)", color: C.violet },
    { label: "C&I Loans YoY % (Right)", color: C.amber },
  ]);
  drawChart("chSloos", {
    rows: S.money, leftKeys: ["sloos_inv"], rightKeys: ["ci_yoy"],
    leftOpts: { includeZero: true }, rightOpts: { includeZero: true },
    leftTickFmt: v => `${fmtNum(v, 0)}%`, rightTickFmt: v => `${fmtNum(v, 0)}%`,
    refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
    lines: [{ key: "sloos_inv", color: C.violet, width: 2.1 }],
    rightLines: [{ key: "ci_yoy", color: C.amber, width: 2.0 }],
    tooltip: r => [
      { label: "SLOOS Net % Tightening", color: C.violet, text: `${fmtSigned(r.sloos, 1)}%` },
      { label: "C&I Loans YoY", color: C.amber, text: `${fmtSigned(r.ci_yoy, 2)}%` },
    ],
  });

  if (state.mmfMode === "alloc") {
    const mmfSeries = [
      { key: "tsy_t", label: "Treasuries", color: C.accent, opacity: 0.72 },
      { key: "priv_repo_t", label: "Private Repo", color: C.emerald, opacity: 0.72 },
      { key: "rrp_t", label: "Fed ON RRP", color: C.violet, opacity: 0.8 },
    ];
    setLegend("legMmf", mmfSeries.map(s => ({ label: s.label, color: s.color, kind: "box" })));
    drawChart("chMmf", {
      rows: S.ofr_mmf, exactZeroFloor: true,
      stackedArea: mmfSeries, leftTickFmt: v => `$${fmtNum(v, 1)}T`,
      tooltip: r => [
        { label: "OFR Total MMF", color: cssVar("--text"), text: `$${fmtNum(r.tot_t, 2)}T` },
        { label: "Treasuries", color: C.accent, text: `$${fmtNum(r.tsy_t, 2)}T` },
        { label: "Private Repo", color: C.emerald, text: `$${fmtNum(r.priv_repo_t, 2)}T` },
        { label: "Fed ON RRP", color: C.violet, text: `$${fmtNum(r.rrp_t, 2)}T` },
      ],
    });
  } else {
    setLegend("legMmf", [
      { label: "Total MMF Assets ($T)", color: C.emerald },
      { label: "Retail MMF ($T)", color: C.cyan },
    ]);
    drawChart("chMmf", {
      rows: S.money, leftKeys: ["mmf_tot_t", "mmf_ret_t"],
      leftOpts: { exactFloor: false, includeZero: false },
      leftTickFmt: v => `$${fmtNum(v, 1)}T`,
      lines: [
        { key: "mmf_tot_t", color: C.emerald, width: 2.2 },
        { key: "mmf_ret_t", color: C.cyan, width: 1.9 },
      ],
      tooltip: r => [
        { label: "Total MMF", color: C.emerald, text: `$${fmtNum(r.mmf_tot_t, 2)}T` },
        { label: "Retail MMF", color: C.cyan, text: `$${fmtNum(r.mmf_ret_t, 2)}T` },
      ],
    });
  }

  // ---- LAYER 4: GLOBAL ----
  const isUsd = state.cbFxMode === "usd";
  document.getElementById("cbMeta").textContent = isUsd
    ? "Fed + ECB + BoJ + BoE Reserves in USD ($T)"
    : `Constant-FX (${DATA.meta.const_fx_ref_date || "2020-01-03"} FX anchor) isolates policy from FX swings`;
  const cbSeries = isUsd ? [
    { key: "fed_usd", label: "Fed", color: C.accent, opacity: 0.72 },
    { key: "ecb_usd", label: "ECB", color: C.violet, opacity: 0.72 },
    { key: "boj_usd", label: "BoJ", color: C.amber, opacity: 0.76 },
    { key: "boe_usd", label: "BoE Res.", color: C.emerald, opacity: 0.85 },
  ] : [
    { key: "fed_usd", label: "Fed", color: C.accent, opacity: 0.72 },
    { key: "ecb_cfx", label: "ECB (Const FX)", color: C.violet, opacity: 0.72 },
    { key: "boj_cfx", label: "BoJ (Const FX)", color: C.amber, opacity: 0.76 },
    { key: "boe_cfx", label: "BoE Res. (Const FX)", color: C.emerald, opacity: 0.85 },
  ];
  setLegend("legGlobalCb", cbSeries.map(s => ({ label: s.label, color: s.color, kind: "box" })));
  drawChart("chGlobalCb", {
    rows: S.global, exactZeroFloor: true,
    stackedArea: cbSeries, leftTickFmt: v => `$${fmtNum(v, 0)}T`,
    tooltip: r => [
      { label: isUsd ? "G3 Total (USD)" : "G3 Total (Const FX)", color: cssVar("--text"), text: `$${fmtNum(isUsd ? r.g3_usd : r.g3_cfx, 2)}T` },
      { label: "Fed", color: C.accent, text: `$${fmtNum(r.fed_usd, 2)}T` },
      { label: "ECB", color: C.violet, text: `$${fmtNum(isUsd ? r.ecb_usd : r.ecb_cfx, 2)}T` },
      { label: "BoJ", color: C.amber, text: `$${fmtNum(isUsd ? r.boj_usd : r.boj_cfx, 2)}T` },
      { label: "BoE Reserves", color: C.emerald, text: `$${fmtNum(isUsd ? r.boe_usd : r.boe_cfx, 2)}T` },
    ],
  });

  setLegend("legG5M2", [
    { label: "Global G5 M2 ($T)", color: C.cyan },
    { label: "G5 YoY % (Right)", color: C.emerald },
    { label: "G5 3M Ann. % (R)", color: C.amber, kind: "dashed" },
  ]);
  drawChart("chG5M2", {
    rows: S.global, leftKeys: ["g5_usd"], rightKeys: ["g5_yoy", "g5_3m_ann"],
    rightOpts: { includeZero: true },
    leftTickFmt: v => `$${fmtNum(v, 0)}T`, rightTickFmt: v => `${fmtNum(v, 0)}%`,
    refLines: [{ value: 0, axis: "right", color: cssVar("--axis"), width: 1.0 }],
    lines: [{ key: "g5_usd", color: C.cyan, width: 2.1 }],
    rightLines: [
      { key: "g5_yoy", color: C.emerald, width: 2.1 },
      { key: "g5_3m_ann", color: C.amber, width: 1.4, dash: "4,3" },
    ],
    tooltip: r => [
      { label: "Global G5 Total (USD)", color: C.cyan, text: `$${fmtNum(r.g5_usd, 1)}T` },
      { label: "G5 YoY (USD)", color: C.emerald, text: `${fmtSigned(r.g5_yoy, 2)}%` },
      { label: "G5 3M Ann. (USD)", color: C.amber, text: `${fmtSigned(r.g5_3m_ann, 2)}%` },
      { label: "G5 YoY (Const FX)", color: C.slate, text: `${fmtSigned(r.g5_cfx_yoy, 2)}%` },
    ],
  });

  if (state.glContribMode === "contrib") {
    const cSeries = [
      { key: "contrib_cn", label: "China M2", color: C.rose },
      { key: "contrib_us", label: "US M2", color: C.accent },
      { key: "contrib_ea", label: "Eurozone M3", color: C.violet },
      { key: "contrib_jp", label: "Japan M2", color: C.amber },
      { key: "contrib_uk", label: "UK M4", color: C.emerald },
    ];
    setLegend("legGlContrib", [...cSeries.map(s => ({ label: s.label, color: s.color, kind: "box" })), { label: "Total G5 YoY", color: cssVar("--text") }]);
    // Downsample bars if >160 points so bars stay legible
    const rawGlob = filterRows(S.global || []);
    const stride = rawGlob.length > 140 ? Math.ceil(rawGlob.length / 100) : 1;
    const barRows = rawGlob.filter((_, idx) => idx % stride === 0 || idx === rawGlob.length - 1);
    drawChart("chGlContrib", {
      rows: barRows, alreadyFiltered: true,
      stackedBar: cSeries, leftKeys: ["g5_yoy"],
      lines: [{ key: "g5_yoy", color: cssVar("--text"), width: 1.7 }],
      leftTickFmt: v => `${fmtNum(v, 0)}%`,
      tooltip: r => [
        { label: "Total G5 YoY", color: cssVar("--text"), text: `${fmtSigned(r.g5_yoy, 2)}%` },
        ...cSeries.map(s => ({ label: s.label, color: s.color, text: `${fmtSigned(r[s.key], 2)} pp` })),
      ],
    });
  } else {
    setLegend("legGlContrib", [
      { label: "China M2 YoY %", color: C.rose },
      { label: "China M1 YoY %", color: C.amber },
    ]);
    drawChart("chGlContrib", {
      rows: S.global, leftKeys: ["cn_m2_yoy", "cn_m1_yoy"],
      leftOpts: { includeZero: true }, leftTickFmt: v => `${fmtNum(v, 0)}%`,
      refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
      lines: [
        { key: "cn_m2_yoy", color: C.rose, width: 2.1 },
        { key: "cn_m1_yoy", color: C.amber, width: 1.9 },
      ],
      tooltip: r => [
        { label: "China M2 YoY", color: C.rose, text: `${fmtSigned(r.cn_m2_yoy, 1)}% ($${fmtNum(r.cn_m2_usd, 1)}T)` },
        { label: "China M1 YoY", color: C.amber, text: `${fmtSigned(r.cn_m1_yoy, 1)}%` },
      ],
    });
  }

  setLegend("legUsdStables", [
    { label: "Broad USD (DTWEXBGS)", color: C.blue },
    { label: "DXY Index", color: C.cyan, kind: "dashed" },
    { label: "USD Stablecoins ($B, R)", color: C.emerald },
  ]);
  drawChart("chUsdStables", {
    rows: S.global, leftKeys: ["dtwex", "dxy"], rightKeys: ["stables_b"],
    leftTickFmt: v => fmtNum(v, 0), rightTickFmt: v => `$${fmtNum(v, 0)}B`,
    lines: [
      { key: "dtwex", color: C.blue, width: 2.0 },
      { key: "dxy", color: C.cyan, width: 1.4, dash: "4,3" },
    ],
    rightLines: [{ key: "stables_b", color: C.emerald, width: 2.2 }],
    tooltip: r => [
      { label: "Broad USD (DTWEXBGS)", color: C.blue, text: fmtNum(r.dtwex, 2) },
      { label: "DXY Index", color: C.cyan, text: fmtNum(r.dxy, 2) },
      { label: "USD Stablecoins", color: C.emerald, text: `$${fmtNum(r.stables_b, 1)}B` },
      { label: "Stablecoins YoY", color: C.slate, text: `${fmtSigned(r.stables_yoy, 1)}%` },
    ],
  });

  // ---- LAYER 5: STRESS & DEPTH ----
  setLegend("legVol", [
    { label: "MOVE (Bond Vol)", color: C.rose },
    { label: "VIX (Equity Vol)", color: C.amber },
    { label: "VIX / VIX3M (Right)", color: C.violet },
  ]);
  drawChart("chVol", {
    rows: S.stress, leftKeys: ["move", "vix"], rightKeys: ["vix_ratio"],
    leftTickFmt: v => fmtNum(v, 0), rightTickFmt: v => fmtNum(v, 2),
    refLines: [{ value: 1.0, axis: "right", color: C.rose, dash: "3,3", width: 0.9, label: "1.0 Inversion" }],
    lines: [
      { key: "move", color: C.rose, width: 2.1 },
      { key: "vix", color: C.amber, width: 1.7 },
    ],
    rightLines: [{ key: "vix_ratio", color: C.violet, width: 1.4 }],
    tooltip: r => [
      { label: "MOVE Index", color: C.rose, text: fmtNum(r.move, 1) },
      { label: "VIX Index", color: C.amber, text: fmtNum(r.vix, 1) },
      { label: "VIX / VIX3M", color: C.violet, text: fmtNum(r.vix_ratio, 3) },
    ],
  });

  if (state.ofrFsiMode === "cat") {
    const fsiCats = [
      { key: "credit", label: "Credit", color: C.rose, width: 1.4 },
      { key: "funding", label: "Funding", color: C.violet, width: 1.5 },
      { key: "volatility", label: "Volatility", color: C.amber, width: 1.4 },
      { key: "safe_assets", label: "Safe Assets", color: C.cyan, width: 1.2 },
      { key: "equity_val", label: "Equity Val.", color: C.emerald, width: 1.2 },
    ];
    setLegend("legOfrFsi", [{ label: "OFR FSI Total", color: cssVar("--text") }, ...fsiCats]);
    drawChart("chOfrFsi", {
      rows: S.ofr_fsi, leftKeys: ["fsi", "credit", "funding", "volatility", "safe_assets", "equity_val"],
      leftOpts: { includeZero: true }, leftTickFmt: v => fmtNum(v, 1),
      refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
      lines: [{ key: "fsi", color: cssVar("--text"), width: 2.2 }, ...fsiCats],
      tooltip: r => [
        { label: "OFR FSI Total", color: cssVar("--text"), text: fmtSigned(r.fsi, 2) },
        ...fsiCats.map(s => ({ label: s.label, color: s.color, text: fmtSigned(r[s.key], 2) })),
      ],
    });
  } else {
    const fsiRegs = [
      { key: "us", label: "United States", color: C.accent, width: 1.7 },
      { key: "oae", label: "Other Advanced", color: C.violet, width: 1.5 },
      { key: "em", label: "Emerging Markets", color: C.amber, width: 1.5 },
    ];
    setLegend("legOfrFsi", [{ label: "OFR FSI Total", color: cssVar("--text") }, ...fsiRegs]);
    drawChart("chOfrFsi", {
      rows: S.ofr_fsi, leftKeys: ["fsi", "us", "oae", "em"],
      leftOpts: { includeZero: true }, leftTickFmt: v => fmtNum(v, 1),
      refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
      lines: [{ key: "fsi", color: cssVar("--text"), width: 2.2 }, ...fsiRegs],
      tooltip: r => [
        { label: "OFR FSI Total", color: cssVar("--text"), text: fmtSigned(r.fsi, 2) },
        ...fsiRegs.map(s => ({ label: s.label, color: s.color, text: fmtSigned(r[s.key], 2) })),
      ],
    });
  }

  if (state.nfciMode === "headline") {
    setLegend("legNfci", [
      { label: "Chicago Fed NFCI", color: C.accent },
      { label: "Adjusted NFCI (ANFCI)", color: C.cyan, kind: "dashed" },
      { label: "St. Louis Fed STLFSI4", color: C.amber },
    ]);
    drawChart("chNfci", {
      rows: S.stress, leftKeys: ["nfci", "anfci", "stlfsi"],
      leftOpts: { includeZero: true }, leftTickFmt: v => fmtNum(v, 1),
      refLines: [{ value: 0, color: C.rose, dash: "3,3", width: 1.0, label: "Tighter > 0" }],
      lines: [
        { key: "nfci", color: C.accent, width: 2.1 },
        { key: "anfci", color: C.cyan, width: 1.5, dash: "4,3" },
        { key: "stlfsi", color: C.amber, width: 1.9 },
      ],
      tooltip: r => [
        { label: "NFCI", color: C.accent, text: fmtSigned(r.nfci, 3) },
        { label: "ANFCI", color: C.cyan, text: fmtSigned(r.anfci, 3) },
        { label: "STLFSI4", color: C.amber, text: fmtSigned(r.stlfsi, 3) },
      ],
    });
  } else {
    setLegend("legNfci", [
      { label: "Leverage", color: C.violet },
      { label: "Credit", color: C.rose },
      { label: "Risk", color: C.amber },
    ]);
    drawChart("chNfci", {
      rows: S.stress, leftKeys: ["nfci_lev", "nfci_cred", "nfci_risk"],
      leftOpts: { includeZero: true }, leftTickFmt: v => fmtNum(v, 1),
      refLines: [{ value: 0, color: cssVar("--axis"), width: 1.0 }],
      lines: [
        { key: "nfci_lev", color: C.violet, width: 2.0 },
        { key: "nfci_cred", color: C.rose, width: 1.9 },
        { key: "nfci_risk", color: C.amber, width: 1.9 },
      ],
      tooltip: r => [
        { label: "NFCI Leverage", color: C.violet, text: fmtSigned(r.nfci_lev, 3) },
        { label: "NFCI Credit", color: C.rose, text: fmtSigned(r.nfci_cred, 3) },
        { label: "NFCI Risk", color: C.amber, text: fmtSigned(r.nfci_risk, 3) },
      ],
    });
  }

  if (state.depthMode === "oas") {
    setLegend("legDepth", [
      { label: "High Yield OAS (%)", color: C.rose },
      { label: "IG OAS (%)", color: C.accent },
      { label: "CCC Distress OAS (R, %)", color: C.amber },
    ]);
    drawChart("chDepth", {
      rows: S.stress, leftKeys: ["hy_oas", "ig_oas"], rightKeys: ["ccc_oas"],
      leftTickFmt: v => `${fmtNum(v, 1)}%`, rightTickFmt: v => `${fmtNum(v, 0)}%`,
      lines: [
        { key: "hy_oas", color: C.rose, width: 2.1 },
        { key: "ig_oas", color: C.accent, width: 1.8 },
      ],
      rightLines: [{ key: "ccc_oas", color: C.amber, width: 1.5 }],
      tooltip: r => [
        { label: "HY OAS", color: C.rose, text: `${fmtNum(r.hy_oas, 2)}%` },
        { label: "IG OAS", color: C.accent, text: `${fmtNum(r.ig_oas, 2)}%` },
        { label: "CCC OAS", color: C.amber, text: `${fmtNum(r.ccc_oas, 2)}%` },
      ],
    });
  } else if (state.depthMode === "amihud") {
    setLegend("legDepth", [
      { label: "HYG Illiquidity", color: C.rose },
      { label: "TLT Illiquidity", color: C.violet },
      { label: "SPY Illiquidity", color: C.cyan },
    ]);
    drawChart("chDepth", {
      rows: S.amihud, leftKeys: ["hyg", "tlt", "spy"],
      leftTickFmt: v => fmtNum(v, 1),
      lines: [
        { key: "hyg", color: C.rose, width: 1.8 },
        { key: "tlt", color: C.violet, width: 1.7 },
        { key: "spy", color: C.cyan, width: 1.6 },
      ],
      tooltip: r => [
        { label: "HYG Amihud (20D)", color: C.rose, text: fmtNum(r.hyg, 2) },
        { label: "TLT Amihud (20D)", color: C.violet, text: fmtNum(r.tlt, 2) },
        { label: "SPY Amihud (20D)", color: C.cyan, text: fmtNum(r.spy, 2) },
      ],
    });
  } else {
    setLegend("legDepth", [
      { label: "SPY $ Volume ($B)", color: C.cyan },
      { label: "TLT $ Volume ($B, R)", color: C.violet },
      { label: "HYG $ Volume ($B, R)", color: C.rose },
    ]);
    drawChart("chDepth", {
      rows: S.amihud, leftKeys: ["spy_dvol"], rightKeys: ["tlt_dvol", "hyg_dvol"],
      leftTickFmt: v => `$${fmtNum(v, 0)}B`, rightTickFmt: v => `$${fmtNum(v, 1)}B`,
      lines: [{ key: "spy_dvol", color: C.cyan, width: 1.8 }],
      rightLines: [
        { key: "tlt_dvol", color: C.violet, width: 1.6 },
        { key: "hyg_dvol", color: C.rose, width: 1.6 },
      ],
      tooltip: r => [
        { label: "SPY 20D Avg $ Vol", color: C.cyan, text: `$${fmtNum(r.spy_dvol, 1)}B` },
        { label: "TLT 20D Avg $ Vol", color: C.violet, text: `$${fmtNum(r.tlt_dvol, 2)}B` },
        { label: "HYG 20D Avg $ Vol", color: C.rose, text: `$${fmtNum(r.hyg_dvol, 2)}B` },
      ],
    });
  }
}

function renderFooter() {
  const statusMap = (DATA.meta && DATA.meta.source_status) || {};
  const entries = Object.entries(statusMap);
  const okCount = entries.filter(([, v]) => v.status === "ok").length;
  const fbCount = entries.filter(([, v]) => v.status === "cached_fallback").length;
  document.getElementById("footerSummary").textContent =
    `${okCount}/${entries.length} feeds live` + (fbCount ? ` · ${fbCount} cached fallback` : "");
  document.getElementById("sourceGrid").innerHTML = entries.map(([name, info]) => {
    const pCls = info.status === "ok" ? "pill-ok" : info.status === "cached_fallback" ? "pill-warn" : "pill-alert";
    return `
      <div class="source-chip">
        <div class="source-chip-top"><span>${name}</span><span class="pill ${pCls}">${info.status === "ok" ? "LIVE" : info.status === "cached_fallback" ? "CACHED" : "ERR"}</span></div>
        <div class="source-chip-sub">latest: ${info.last_date || "—"} · ${info.transport || "—"} · n=${info.count || 0}</div>
      </div>
    `;
  }).join("");
}

function applyViewFilter() {
  document.querySelectorAll(".section-block").forEach(sec => {
    const s = sec.dataset.section;
    sec.classList.toggle("hidden", state.view !== "all" && s !== state.view);
  });
}

function escHtml(s) {
  return String(s ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function renderObservations() {
  const wrap = document.getElementById("obsSection");
  const banner = document.getElementById("obsBanner");
  const grid = document.getElementById("obsGrid");
  if (!wrap || !banner || !grid) return;
  const obs = DATA.observations;
  if (!obs || !obs.items || !obs.items.length) {
    wrap.style.display = "none";
    return;
  }
  wrap.style.display = "";
  const reg = (DATA.composite && DATA.composite.overall_regime) || { color: "#f59e0b" };
  const b = obs.breadth || { supportive: 0, neutral: 0, tight: 0, total: 0 };
  const tagList = (arr, cls) => (arr || []).map(d =>
    `<span class="obs-tag ${cls}" title="${escHtml(d.label)}: ${escHtml(d.display_val)} (score ${fmtNum(d.score, 0)})">${escHtml(d.label)}: <strong>${escHtml(d.display_val)}</strong></span>`
  ).join("");
  const sevColor = lvl => ({
    ok: cssVar("--emerald"),
    cool: cssVar("--cyan"),
    warn: cssVar("--amber"),
    orange: cssVar("--orange"),
    alert: cssVar("--rose"),
  }[lvl] || cssVar("--slate"));

  banner.style.borderLeftColor = reg.color;
  banner.innerHTML = `
    <div class="obs-banner-top">
      <div class="obs-headline">${escHtml(obs.headline || "")}</div>
      <div class="obs-breadth">
        <span class="pill pill-ok">${b.supportive} Supportive</span>
        <span class="pill pill-warn">${b.neutral} Neutral</span>
        <span class="pill pill-alert">${b.tight} Tight / Stress</span>
      </div>
    </div>
    <div class="obs-tags-row">
      <div class="obs-tags-group"><span class="obs-tags-lbl">Top Tailwinds:</span>${tagList(obs.top_drivers, "tailwind")}</div>
      <div class="obs-tags-group"><span class="obs-tags-lbl">Key Drags:</span>${tagList(obs.top_drags, "drag")}</div>
    </div>
  `;

  grid.innerHTML = obs.items.map(it => {
    const col = sevColor(it.severity);
    const isTab = ["fed", "repo", "money", "global", "stress"].includes(it.pillar_key);
    const pBadgeCls = isTab ? `pill-${it.pillar_key}` : "pill-neutral";
    const chipAttr = isTab
      ? `class="pill ${pBadgeCls} obs-jump" data-jump="${it.pillar_key}" title="Open ${escHtml(it.pillar_label)} tab"`
      : `class="pill ${pBadgeCls} obs-jump" data-jump="scorecard" title="Jump to Scorecard"`;
    return `
      <article class="obs-card" style="border-top:2px solid ${col}">
        <div class="obs-card-head">
          <span ${chipAttr}>${escHtml(it.pillar_label)}${isTab ? " &#8599;" : ""}</span>
          <span class="pill ${pillClass(it.severity)}">${escHtml(it.metric_badge)}</span>
        </div>
        <div class="obs-card-title">${escHtml(it.title)}</div>
        <p class="obs-card-body">${escHtml(it.body)}</p>
      </article>
    `;
  }).join("");

  grid.querySelectorAll(".obs-jump").forEach(el => {
    el.addEventListener("click", () => {
      const target = el.dataset.jump;
      if (target === "scorecard") {
        const sc = document.getElementById("scorecardTitle");
        if (sc) sc.scrollIntoView({ behavior: "smooth", block: "start" });
        return;
      }
      state.view = target;
      document.querySelectorAll("#navTabs .nav-tab").forEach(btn => btn.classList.toggle("active", btn.dataset.view === state.view));
      applyViewFilter();
      renderAllCharts();
      window.scrollTo({ top: 0, behavior: "smooth" });
    });
  });
}

function renderEverything() {
  renderHeaderAndKpis();
  renderObservations();
  renderScorecard();
  applyViewFilter();
  renderAllCharts();
  renderFooter();
}

// ================= WIRING =================
function wireToggle(id, stateKey, numeric = false) {
  const grp = document.getElementById(id);
  if (!grp) return;
  grp.querySelectorAll("button").forEach(btn => {
    btn.addEventListener("click", () => {
      state[stateKey] = numeric ? Number(btn.dataset.val) : btn.dataset.val;
      grp.querySelectorAll("button").forEach(b => b.classList.toggle("active", b === btn));
      renderAllCharts();
    });
  });
}

document.getElementById("rangeGroup").querySelectorAll("button").forEach(btn => {
  btn.addEventListener("click", () => {
    state.range = btn.dataset.range;
    document.querySelectorAll("#rangeGroup button").forEach(b => b.classList.toggle("active", b === btn));
    renderAllCharts();
  });
});
document.getElementById("navTabs").querySelectorAll(".nav-tab").forEach(btn => {
  btn.addEventListener("click", () => {
    state.view = btn.dataset.view;
    document.querySelectorAll("#navTabs .nav-tab").forEach(b => b.classList.toggle("active", b === btn));
    applyViewFilter();
    renderAllCharts();
  });
});
document.getElementById("themeBtn").addEventListener("click", () => {
  state.theme = state.theme === "dark" ? "light" : "dark";
  applyTheme();
  renderAllCharts();
});
document.getElementById("ovDriverSelect").addEventListener("change", e => { state.ovDriver = e.target.value; renderAllCharts(); });
document.getElementById("ovAssetSelect").addEventListener("change", e => { state.ovAsset = e.target.value; renderAllCharts(); });
document.getElementById("scFilterPills").querySelectorAll(".filter-pill").forEach(btn => {
  btn.addEventListener("click", () => {
    state.scPillar = btn.dataset.pillar;
    document.querySelectorAll("#scFilterPills .filter-pill").forEach(b => b.classList.toggle("active", b === btn));
    renderScorecard();
  });
});
document.getElementById("scSearch").addEventListener("input", e => { state.scSearch = e.target.value; renderScorecard(); });

wireToggle("compModeToggle", "compMode");
wireToggle("ovLeadToggle", "ovLead", true);
wireToggle("ofrRepoToggle", "ofrRepoMode");
wireToggle("dealerToggle", "dealerMode");
wireToggle("mmfToggle", "mmfMode");
wireToggle("cbFxToggle", "cbFxMode");
wireToggle("glContribToggle", "glContribMode");
wireToggle("ofrFsiToggle", "ofrFsiMode");
wireToggle("nfciToggle", "nfciMode");
wireToggle("depthToggle", "depthMode");

let _rt;
window.addEventListener("resize", () => { clearTimeout(_rt); _rt = setTimeout(renderAllCharts, 140); });

// ================= 4-WAY REFRESH ENGINE =================
const PAT_KEY = "mkt-liq-gh-pat";
const refreshState = { busy: false, localApi: false };

function repoInfo() {
  return {
    owner: (DATA.meta && DATA.meta.repo_owner) || "msmwong",
    repo: (DATA.meta && DATA.meta.repo_name) || "market-liquidity-dashboard",
    workflow: (DATA.meta && DATA.meta.workflow_file) || "update.yml",
  };
}
function showToast(msg, isError = false) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.classList.toggle("error", isError);
  el.classList.add("show");
  clearTimeout(el._t);
  el._t = setTimeout(() => el.classList.remove("show"), 5000);
}
function setStatusLog(htmlMsg) {
  const log = document.getElementById("refreshStatusLog");
  log.innerHTML = htmlMsg;
  log.classList.add("visible");
}
function setBusy(b) {
  refreshState.busy = b;
  document.getElementById("refreshBtnIcon").classList.toggle("spin", b);
  ["triggerGhBtn", "pullLatestBtn", "localRefreshBtn"].forEach(id => {
    const el = document.getElementById(id); if (el) el.disabled = b;
  });
}
function updatePatUi() {
  const saved = localStorage.getItem(PAT_KEY) || "";
  document.getElementById("ghPatInput").value = saved;
  document.getElementById("patSummary").textContent = saved
    ? "GitHub Access Token configured (browser-local) — click to edit"
    : "Configure GitHub Access Token (one-time browser setup)";
}
async function detectLocalServer() {
  if (!window.location.protocol.startsWith("http")) return;
  try {
    const ctrl = new AbortController();
    const tid = setTimeout(() => ctrl.abort(), 1400);
    const resp = await fetch("/api/status", { cache: "no-store", signal: ctrl.signal });
    clearTimeout(tid);
    if (resp.ok) {
      const info = await resp.json();
      if (info && info.local_refresh_server) {
        refreshState.localApi = true;
        document.getElementById("localServerBox").style.display = "flex";
      }
    }
  } catch (_) {}
}
async function fetchLatestRunStatus() {
  const { owner, repo, workflow } = repoInfo();
  const badge = document.getElementById("ghRunBadge");
  const pat = localStorage.getItem(PAT_KEY) || "";
  const headers = { Accept: "application/vnd.github+json" };
  if (pat) headers.Authorization = `Bearer ${pat}`;
  try {
    const resp = await fetch(`https://api.github.com/repos/${owner}/${repo}/actions/workflows/${workflow}/runs?per_page=1`, { headers, cache: "no-store" });
    if (!resp.ok) { badge.textContent = "Status unavailable"; return null; }
    const j = await resp.json();
    const run = (j.workflow_runs || [])[0];
    if (!run) { badge.textContent = "No runs yet"; return null; }
    if (run.status === "completed") {
      badge.className = `pill ${run.conclusion === "success" ? "pill-ok" : "pill-warn"}`;
      badge.textContent = `Last: ${run.conclusion} (${run.updated_at.slice(0, 10)})`;
    } else {
      badge.className = "pill pill-cool";
      badge.textContent = `Running: ${run.status}`;
    }
    return run;
  } catch (_) { badge.textContent = "Offline"; return null; }
}
async function pullLatestPublishedData(preferGitHubSha = true) {
  const { owner, repo } = repoInfo();
  const pat = localStorage.getItem(PAT_KEY) || "";
  const prevStamp = DATA.meta && DATA.meta.generated_at_utc;
  const candidates = [];
  if (preferGitHubSha) {
    try {
      const headers = { Accept: "application/vnd.github+json" };
      if (pat) headers.Authorization = `Bearer ${pat}`;
      const cr = await fetch(`https://api.github.com/repos/${owner}/${repo}/commits/main`, { headers, cache: "no-store" });
      if (cr.ok) {
        const cj = await cr.json();
        if (cj && cj.sha) candidates.push(`https://raw.githubusercontent.com/${owner}/${repo}/${cj.sha}/data/liquidity_data.json`);
      }
    } catch (_) {}
  }
  candidates.push(`https://raw.githubusercontent.com/${owner}/${repo}/main/data/liquidity_data.json?t=${Date.now()}`);
  if (window.location.protocol.startsWith("http")) candidates.push(`./data/liquidity_data.json?t=${Date.now()}`);

  let fresh = null;
  for (const url of candidates) {
    try {
      const r = await fetch(url, { cache: "no-store" });
      if (r.ok) {
        const p = await r.json();
        if (p && p.meta && p.composite && p.series) { fresh = p; break; }
      }
    } catch (_) {}
  }
  if (!fresh) throw new Error("Could not fetch latest liquidity_data.json from GitHub or local host.");
  DATA = fresh;
  renderEverything();
  const stamp = DATA.meta.generated_at_hkt || DATA.meta.generated_at_utc;
  const changed = fresh.meta.generated_at_utc !== prevStamp;
  showToast(changed ? `Updated (${stamp}) · Score: ${fmtNum(DATA.composite.overall_score, 1)}/100` : `Already latest (${stamp})`);
  return changed;
}
async function triggerGithubRefresh() {
  const pat = (localStorage.getItem(PAT_KEY) || "").trim();
  if (!pat) {
    document.getElementById("patDetails").open = true;
    setStatusLog("Save a fine-grained GitHub token first (Actions: Read &amp; write on this repo), or click <b>Open GitHub Actions</b>.");
    return;
  }
  const { owner, repo, workflow } = repoInfo();
  const reason = (document.getElementById("refreshReason").value || "").trim() || "on-demand dashboard refresh";
  const sendEmail = document.getElementById("refreshSendEmail").checked ? "true" : "false";
  setBusy(true);
  const triggeredAt = Date.now();
  setStatusLog(`Dispatching <code>${workflow}</code>...`);
  try {
    const resp = await fetch(`https://api.github.com/repos/${owner}/${repo}/actions/workflows/${workflow}/dispatches`, {
      method: "POST",
      headers: { Accept: "application/vnd.github+json", Authorization: `Bearer ${pat}`, "Content-Type": "application/json" },
      body: JSON.stringify({ ref: "main", inputs: { send_email: sendEmail, reason } }),
    });
    if (!resp.ok) throw new Error(`GitHub API HTTP ${resp.status}: ${(await resp.text()).slice(0, 160)}`);
    setStatusLog("Workflow dispatched! Waiting for GitHub Actions runner...");
    const deadline = Date.now() + 240000;
    let runUrl = `https://github.com/${owner}/${repo}/actions/workflows/${workflow}`, matched = null;
    while (Date.now() < deadline) {
      await new Promise(r => setTimeout(r, 5000));
      const run = await fetchLatestRunStatus();
      const elapsed = Math.round((Date.now() - triggeredAt) / 1000);
      if (run && Date.parse(run.created_at) >= triggeredAt - 15000) { matched = run; runUrl = run.html_url; }
      if (matched) {
        if (matched.status === "completed") {
          if (matched.conclusion === "success") {
            setStatusLog(`Workflow succeeded in ${elapsed}s (<a href="${runUrl}" target="_blank" rel="noopener">view run</a>). Hot-reloading...`);
            await pullLatestPublishedData(true);
            setStatusLog(`Done! Hot-reloaded (${DATA.meta.generated_at_hkt}). <a href="${runUrl}" target="_blank" rel="noopener">View run &#8599;</a>`);
          } else {
            setStatusLog(`Workflow ended: <b>${matched.conclusion}</b>. <a href="${runUrl}" target="_blank" rel="noopener">Inspect logs &#8599;</a>`);
            showToast(`Workflow ended: ${matched.conclusion}`, true);
          }
          setBusy(false); return;
        }
        setStatusLog(`GitHub Actions: <b>${matched.status}</b> (${elapsed}s) · <a href="${runUrl}" target="_blank" rel="noopener">watch &#8599;</a>`);
      } else {
        setStatusLog(`Queued on GitHub Actions (${elapsed}s) · <a href="${runUrl}" target="_blank" rel="noopener">open runs &#8599;</a>`);
      }
    }
    setStatusLog(`Still running after 4m — <a href="${runUrl}" target="_blank" rel="noopener">check Actions &#8599;</a>.`);
  } catch (err) {
    setStatusLog(`Error: ${err.message}`);
    showToast("Refresh failed", true);
  } finally { setBusy(false); }
}
async function runLocalRefresh() {
  setBusy(true);
  setStatusLog("Running local <code>update_dashboard.py</code> across all public feeds...");
  try {
    const r = await fetch("/api/refresh", { method: "POST", cache: "no-store" });
    const p = await r.json();
    if (!r.ok || !p.ok) throw new Error(p.error || `HTTP ${r.status}`);
    DATA = p.dataset;
    renderEverything();
    setStatusLog(`Local refresh complete (${DATA.meta.generated_at_hkt})!`);
    showToast(`Refreshed locally! Score: ${fmtNum(DATA.composite.overall_score, 1)}/100`);
  } catch (err) {
    setStatusLog(`Local refresh error: ${err.message}`);
    showToast("Local refresh failed", true);
  } finally { setBusy(false); }
}
function openRefreshModal() {
  const { owner, repo, workflow } = repoInfo();
  document.getElementById("openGhActionsLink").href = `https://github.com/${owner}/${repo}/actions/workflows/${workflow}`;
  document.getElementById("currentDataStamp").textContent = (DATA.meta && (DATA.meta.generated_at_hkt || DATA.meta.generated_at_utc)) || "—";
  updatePatUi();
  document.getElementById("refreshModal").classList.add("open");
  detectLocalServer();
  fetchLatestRunStatus();
}
function closeRefreshModal() { document.getElementById("refreshModal").classList.remove("open"); }

document.getElementById("refreshOpenBtn").addEventListener("click", openRefreshModal);
document.getElementById("refreshCloseBtn").addEventListener("click", closeRefreshModal);
document.getElementById("refreshModal").addEventListener("click", e => { if (e.target.id === "refreshModal") closeRefreshModal(); });
document.addEventListener("keydown", e => {
  if (e.key === "Escape") { closeRefreshModal(); closeGuideModal(); }
});
window.addEventListener("scroll", hideTooltip, { passive: true });
document.getElementById("savePatBtn").addEventListener("click", () => {
  const v = document.getElementById("ghPatInput").value.trim();
  if (!v) { showToast("Enter a token first", true); return; }
  localStorage.setItem(PAT_KEY, v); updatePatUi(); document.getElementById("patDetails").open = false;
  showToast("Token saved in browser"); fetchLatestRunStatus();
});
document.getElementById("clearPatBtn").addEventListener("click", () => {
  localStorage.removeItem(PAT_KEY); updatePatUi(); showToast("Token cleared");
});
document.getElementById("triggerGhBtn").addEventListener("click", triggerGithubRefresh);
document.getElementById("localRefreshBtn").addEventListener("click", runLocalRefresh);
document.getElementById("pullLatestBtn").addEventListener("click", async () => {
  setBusy(true);
  setStatusLog("Fetching latest <code>liquidity_data.json</code> from GitHub...");
  try {
    const changed = await pullLatestPublishedData(true);
    setStatusLog(changed ? `Updated (${DATA.meta.generated_at_hkt}).` : `Already latest (${DATA.meta.generated_at_hkt}).`);
  } catch (err) {
    setStatusLog(`Pull failed: ${err.message}`); showToast("Pull failed", true);
  } finally { setBusy(false); }
});

// ================= ATTACHED USER GUIDE & CHART INFO TRIGGERS =================
function setActiveGuidePill(sectionId) {
  document.querySelectorAll("#guideJumpPills .filter-pill").forEach(btn => {
    btn.classList.toggle("active", Boolean(sectionId) && btn.dataset.target === sectionId);
  });
}
function scrollGuideTo(sectionId) {
  const body = document.getElementById("guideBody");
  if (!body || !sectionId) return;
  const target = document.getElementById(sectionId);
  if (!target) return;
  setActiveGuidePill(sectionId);
  target.scrollIntoView({ behavior: "smooth", block: "start" });
}
function openGuideModal(sectionId = null) {
  hideTooltip();
  const { owner, repo } = repoInfo();
  const ghLink = document.getElementById("openGuideGhLink");
  if (ghLink) ghLink.href = `https://github.com/${owner}/${repo}/blob/main/USER_GUIDE.md`;
  const modal = document.getElementById("guideModal");
  if (!modal) return;
  modal.classList.add("open");
  if (sectionId) {
    requestAnimationFrame(() => scrollGuideTo(sectionId));
  } else {
    setActiveGuidePill(null);
  }
}
function closeGuideModal() {
  const modal = document.getElementById("guideModal");
  if (modal) modal.classList.remove("open");
}

const guideOpenBtn = document.getElementById("guideOpenBtn");
if (guideOpenBtn) guideOpenBtn.addEventListener("click", () => openGuideModal());
const footerGuideBtn = document.getElementById("footerGuideBtn");
if (footerGuideBtn) footerGuideBtn.addEventListener("click", () => openGuideModal());
const guideCloseBtn = document.getElementById("guideCloseBtn");
if (guideCloseBtn) guideCloseBtn.addEventListener("click", closeGuideModal);
const guideModalEl = document.getElementById("guideModal");
if (guideModalEl) {
  guideModalEl.addEventListener("click", e => { if (e.target.id === "guideModal") closeGuideModal(); });
}
document.querySelectorAll("#guideJumpPills .filter-pill").forEach(btn => {
  btn.addEventListener("click", () => scrollGuideTo(btn.dataset.target));
});
const guideSearchEl = document.getElementById("guideSearch");
if (guideSearchEl) {
  guideSearchEl.addEventListener("input", e => {
    const content = document.getElementById("guideContent");
    const countEl = document.getElementById("guideMatchCount");
    if (!content) return;
    content.querySelectorAll(".guide-hit").forEach(el => el.classList.remove("guide-hit"));
    const q = (e.target.value || "").trim().toLowerCase();
    if (q.length < 2) {
      if (countEl) countEl.textContent = "";
      return;
    }
    const candidates = content.querySelectorAll("tbody tr, p, li, h2, h3");
    const hits = [];
    candidates.forEach(el => {
      if ((el.textContent || "").toLowerCase().includes(q)) {
        el.classList.add("guide-hit");
        hits.push(el);
      }
    });
    if (countEl) countEl.textContent = `${hits.length} match${hits.length === 1 ? "" : "es"}`;
    if (hits.length) hits[0].scrollIntoView({ behavior: "smooth", block: "center" });
  });
}

function wireChartInfoTriggers() {
  document.querySelectorAll(".chart-card").forEach(card => {
    const wrap = card.querySelector(".chart-wrap[id]");
    const titleEl = card.querySelector(".chart-title");
    if (!wrap || !titleEl || titleEl.querySelector(".chart-info-btn")) return;
    const chartId = wrap.id;
    const meta = getChartGuide(chartId);
    if (!meta) return;
    // Extract title text excluding dynamic badges (e.g. #corrBadge)
    const clone = titleEl.cloneNode(true);
    clone.querySelectorAll(".pill, .chart-info-btn").forEach(n => n.remove());
    const cleanTitle = (clone.textContent || "").replace(/\s+/g, " ").trim() || chartId;

    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "chart-info-btn";
    btn.dataset.chartId = chartId;
    btn.setAttribute("aria-label", `Orientation and thresholds for ${cleanTitle}`);
    btn.innerHTML = "&#9432;";
    titleEl.appendChild(btn);

    const showAt = evt => showTooltip(evt, cleanTitle, [], getChartGuide(chartId), { showHint: true });
    btn.addEventListener("mouseenter", showAt);
    btn.addEventListener("mousemove", showAt);
    btn.addEventListener("focus", () => {
      const r = btn.getBoundingClientRect();
      showAt({ clientX: r.right, clientY: r.top + r.height / 2 });
    });
    btn.addEventListener("mouseleave", hideTooltip);
    btn.addEventListener("blur", hideTooltip);
    btn.addEventListener("click", evt => {
      evt.stopPropagation();
      hideTooltip();
      const g = getChartGuide(chartId);
      openGuideModal(g ? g.sectionId : null);
    });
  });
}

wireChartInfoTriggers();
applyTheme();
renderEverything();
</script>
</body>
</html>
"""


def _guide_heading_id(raw_text: str) -> str:
    """Map known USER_GUIDE.md headings to stable anchor IDs for chart deep-links."""
    low = raw_text.lower().strip()
    if "transmission chain" in low:
        return "guide-sec-chain"
    if "composite scoring" in low:
        return "guide-sec-scoring"
    if "layer-by-layer" in low:
        return "guide-sec-layers"
    m_layer = re.match(r"layer\s+([1-5])\b", low)
    if m_layer:
        return f"guide-sec-layer-{m_layer.group(1)}"
    if "overview tab tools" in low:
        return "guide-sec-overview"
    if "diagnostic playbook" in low:
        return "guide-sec-playbook"
    if "update cadence" in low:
        return "guide-sec-cadence"
    slug = re.sub(r"[^a-z0-9]+", "-", low).strip("-")
    return f"guide-{slug or 'section'}"


def _render_guide_inline_math(expr: str) -> str:
    """Convert simple inline LaTeX tokens from USER_GUIDE.md into clean HTML."""
    s = expr.strip()
    s = s.replace("x_t", "<i>x<sub>t</sub></i>")
    s = re.sub(r"\bW\b", "<i>W</i>", s)
    s = re.sub(r"\bs\b", "<i>s</i>", s)
    s = s.replace("-", "&minus;")
    return f'<span class="guide-inline-math">{s}</span>'


def _render_inline_md(text: str) -> str:
    """Render inline Markdown safely: code spans first, then math, links, bold/italic."""
    escaped = html_lib.escape(text, quote=False)
    tokens: List[str] = []

    def _stash(fragment: str) -> str:
        idx = len(tokens)
        tokens.append(fragment)
        return f"\x00TOK{idx}\x00"

    # 1. Inline code spans (protect $, _, *, brackets inside code)
    escaped = re.sub(r"`([^`]+)`", lambda m: _stash(f"<code>{m.group(1)}</code>"), escaped)
    # 2. Inline math spans ($...$)
    escaped = re.sub(
        r"\$([^$\n]+?)\$",
        lambda m: _stash(_render_guide_inline_math(m.group(1))),
        escaped,
    )
    # 3. Markdown links [label](url)
    def _link_repl(m: re.Match[str]) -> str:
        label = m.group(1)
        href = m.group(2).strip()
        if not href.startswith(("http://", "https://", "mailto:", "#")):
            return m.group(0)
        safe_href = html_lib.escape(href, quote=True)
        return _stash(f'<a href="{safe_href}" target="_blank" rel="noopener">{label}</a>')

    escaped = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", _link_repl, escaped)
    # 4. Bold and italic (asterisk-only so snake_case names are never mangled)
    escaped = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", escaped)
    escaped = re.sub(r"(?<!\*)\*([^*\n]+?)\*(?!\*)", r"<em>\1</em>", escaped)
    # 5. Restore stashed placeholders
    escaped = re.sub(r"\x00TOK(\d+)\x00", lambda m: tokens[int(m.group(1))], escaped)
    return escaped


def _render_guide_chain_html() -> str:
    """Native HTML/CSS 5-layer liquidity transmission diagram (zero external deps)."""
    return (
        '<div class="guide-chain" role="img" aria-label="5-Layer Liquidity Transmission Chain">'
        '<div class="guide-chain-node n-fed"><span class="gc-k">Layer 1 · 25%</span><span class="gc-t">Fed Balance Sheet &amp; Reserves</span></div>'
        '<div class="guide-chain-arrow">&rarr;</div>'
        '<div class="guide-chain-node n-repo"><span class="gc-k">Layer 2 · 20%</span><span class="gc-t">Repo &amp; Money-Market Plumbing</span></div>'
        '<div class="guide-chain-arrow">&rarr;</div>'
        '<div class="guide-chain-branch">'
        '<div class="guide-chain-node n-money"><span class="gc-k">Layer 3 · 15%</span><span class="gc-t">Broad Money, Credit &amp; MMFs</span></div>'
        '<div class="guide-chain-node n-global"><span class="gc-k">Layer 4 · 20%</span><span class="gc-t">Global CBs, G5 M2 &amp; USD</span></div>'
        '</div>'
        '<div class="guide-chain-arrow">&rarr;</div>'
        '<div class="guide-chain-node n-stress"><span class="gc-k">Layer 5 · 20%</span><span class="gc-t">Collateral Vol, Stress &amp; Depth</span></div>'
        '<div class="guide-chain-arrow">&rarr;</div>'
        '<div class="guide-chain-node n-risk"><span class="gc-k">Outcome</span><span class="gc-t">Risk Assets (SPX, GLD, BTC)</span></div>'
        '</div>'
    )


def _render_guide_math_html(expr: str) -> str:
    """Render display math equations from USER_GUIDE.md as styled HTML fractions."""
    if "clip" in expr and "mu" in expr:
        body = (
            '<i>z<sub>t</sub></i> = clip( <i>s</i> &middot; '
            '<span class="math-frac">'
            '<span class="math-num"><i>x<sub>t</sub></i> &minus; &mu;<sub>[<i>t</i>&minus;<i>W</i>+1,&thinsp;<i>t</i>]</sub></span>'
            '<span class="math-den">&sigma;<sub>[<i>t</i>&minus;<i>W</i>+1,&thinsp;<i>t</i>]</sub></span>'
            '</span>, &minus;3.0, +3.0 )'
        )
    elif "Score" in expr and "50" in expr:
        body = (
            'Score<sub><i>t</i></sub> = 50 + '
            '<span class="math-frac">'
            '<span class="math-num">50</span>'
            '<span class="math-den">3</span>'
            '</span>'
            '&thinsp;<i>z<sub>t</sub></i> &nbsp;&isin; [0, 100]'
        )
    else:
        body = html_lib.escape(expr.strip(), quote=False)
    return f'<div class="guide-math">{body}</div>'


def _parse_md_table_row(line: str) -> List[str]:
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [cell.strip() for cell in stripped.split("|")]


def render_user_guide_html(guide_path: Optional[Path] = None) -> str:
    """Convert USER_GUIDE.md into clean, self-contained HTML for the dashboard modal."""
    path = guide_path or (Path(__file__).resolve().parent / "USER_GUIDE.md")
    gh_url = f"https://github.com/{REPO_OWNER}/{REPO_NAME}/blob/main/USER_GUIDE.md"
    if not path.exists():
        return (
            f'<p>User guide file <code>USER_GUIDE.md</code> was not found locally. '
            f'<a href="{gh_url}" target="_blank" rel="noopener">View USER_GUIDE.md on GitHub &#8599;</a>.</p>'
        )

    lines = path.read_text(encoding="utf-8").splitlines()
    out: List[str] = []
    i = 0
    n = len(lines)

    while i < n:
        line = lines[i]
        stripped = line.strip()

        if not stripped:
            i += 1
            continue

        # Horizontal rule
        if re.match(r"^-{3,}$", stripped):
            out.append('<hr class="guide-hr">')
            i += 1
            continue

        # Fenced code block (mermaid -> native HTML diagram)
        m_fence = re.match(r"^(`{3,})(.*)$", stripped)
        if m_fence:
            fence_len = len(m_fence.group(1))
            lang = m_fence.group(2).strip().lower()
            i += 1
            code_lines: List[str] = []
            while i < n and not re.match(rf"^`{{{fence_len},}}\s*$", lines[i].strip()):
                code_lines.append(lines[i])
                i += 1
            if i < n:
                i += 1
            if lang == "mermaid":
                out.append(_render_guide_chain_html())
            else:
                out.append(f'<pre class="guide-pre"><code>{html_lib.escape(chr(10).join(code_lines))}</code></pre>')
            continue

        # Display math $$...$$ (single-line or multi-line)
        if stripped.startswith("$$"):
            if stripped.endswith("$$") and len(stripped) > 4:
                expr = stripped[2:-2]
                i += 1
            else:
                math_lines = [stripped[2:]]
                i += 1
                while i < n and "$$" not in lines[i]:
                    math_lines.append(lines[i])
                    i += 1
                if i < n:
                    end_part = lines[i].split("$$", 1)[0]
                    if end_part:
                        math_lines.append(end_part)
                    i += 1
                expr = " ".join(math_lines)
            out.append(_render_guide_math_html(expr))
            continue

        # Headings (#, ##, ###)
        m_head = re.match(r"^(#{1,4})\s+(.*)$", stripped)
        if m_head:
            lvl = len(m_head.group(1))
            raw_h = m_head.group(2).strip()
            hid = _guide_heading_id(raw_h)
            out.append(f'<h{lvl} id="{hid}">{_render_inline_md(raw_h)}</h{lvl}>')
            i += 1
            continue

        # GitHub Alerts / Blockquotes
        if stripped.startswith(">"):
            bq_lines: List[str] = []
            while i < n and lines[i].strip().startswith(">"):
                bq_lines.append(re.sub(r"^\s*>\s?", "", lines[i]))
                i += 1
            first = bq_lines[0].strip() if bq_lines else ""
            m_alert = re.match(r"^\[!(NOTE|IMPORTANT|TIP|WARNING|CAUTION)\]\s*(.*)$", first, re.I)
            if m_alert:
                kind = m_alert.group(1).lower()
                title = m_alert.group(1).upper()
                body_lines = ([m_alert.group(2)] if m_alert.group(2) else []) + bq_lines[1:]
                body_html = " ".join(_render_inline_md(ln.strip()) for ln in body_lines if ln.strip())
                out.append(
                    f'<div class="guide-alert alert-{kind}">'
                    f'<div class="guide-alert-title">{title}</div>'
                    f'<div class="guide-alert-body">{body_html}</div>'
                    f'</div>'
                )
            else:
                body_html = " ".join(_render_inline_md(ln.strip()) for ln in bq_lines if ln.strip())
                out.append(f'<div class="guide-alert alert-note"><div class="guide-alert-body">{body_html}</div></div>')
            continue

        # GFM Pipe Tables
        if stripped.startswith("|") and i + 1 < n and re.match(r"^\|?[\s:\-|]+\|[\s:\-|]*$", lines[i + 1].strip()):
            headers = _parse_md_table_row(lines[i])
            sep_cells = _parse_md_table_row(lines[i + 1])
            aligns: List[str] = []
            for sc in sep_cells:
                sc_s = sc.strip()
                if sc_s.startswith(":") and sc_s.endswith(":"):
                    aligns.append("center")
                elif sc_s.endswith(":"):
                    aligns.append("right")
                else:
                    aligns.append("left")
            i += 2
            tbody_rows: List[str] = []
            while i < n and lines[i].strip().startswith("|"):
                cells = _parse_md_table_row(lines[i])
                tds = []
                for ci, cell in enumerate(cells):
                    al = aligns[ci] if ci < len(aligns) else "left"
                    tds.append(f'<td style="text-align:{al}">{_render_inline_md(cell)}</td>')
                tbody_rows.append(f"<tr>{''.join(tds)}</tr>")
                i += 1
            ths = []
            for ci, hcell in enumerate(headers):
                al = aligns[ci] if ci < len(aligns) else "left"
                ths.append(f'<th style="text-align:{al}">{_render_inline_md(hcell)}</th>')
            out.append(
                f'<div class="guide-table-wrap"><table class="guide-table">'
                f'<thead><tr>{"".join(ths)}</tr></thead>'
                f'<tbody>{"".join(tbody_rows)}</tbody>'
                f'</table></div>'
            )
            continue

        # Lists (unordered `- ` / ordered `1. `) with 1-level indented sub-bullets
        m_ul = re.match(r"^-\s+(.*)$", line)
        m_ol = re.match(r"^\d+\.\s+(.*)$", line)
        if m_ul or m_ol:
            list_tag = "ul" if m_ul else "ol"
            items_html: List[str] = []
            while i < n:
                cur = lines[i]
                if not cur.strip():
                    break
                if list_tag == "ul":
                    m_item = re.match(r"^-\s+(.*)$", cur)
                else:
                    m_item = re.match(r"^\d+\.\s+(.*)$", cur)
                if not m_item:
                    break
                item_content = _render_inline_md(m_item.group(1).strip())
                i += 1
                sub_items: List[str] = []
                while i < n:
                    m_sub = re.match(r"^\s{2,}-\s+(.*)$", lines[i])
                    if not m_sub:
                        break
                    sub_items.append(f"<li>{_render_inline_md(m_sub.group(1).strip())}</li>")
                    i += 1
                if sub_items:
                    item_content += f'<ul class="guide-sublist">{"".join(sub_items)}</ul>'
                items_html.append(f"<li>{item_content}</li>")
            out.append(f"<{list_tag}>{''.join(items_html)}</{list_tag}>")
            continue

        # Regular paragraph
        para_lines: List[str] = []
        while i < n:
            cur = lines[i]
            cur_s = cur.strip()
            if (
                not cur_s
                or re.match(r"^-{3,}$", cur_s)
                or re.match(r"^`{3,}", cur_s)
                or cur_s.startswith("$$")
                or re.match(r"^#{1,4}\s+", cur_s)
                or cur_s.startswith(">")
                or (cur_s.startswith("|") and i + 1 < n and re.match(r"^\|?[\s:\-|]+\|[\s:\-|]*$", lines[i + 1].strip()))
                or re.match(r"^-\s+", cur)
                or re.match(r"^\d+\.\s+", cur)
            ):
                break
            para_lines.append(cur_s)
            i += 1
        if para_lines:
            out.append(f"<p>{_render_inline_md(' '.join(para_lines))}</p>")

    return "\n".join(out)


def render_html(dataset: Dict[str, Any], guide_path: Optional[Path] = None) -> str:
    payload = json.dumps(dataset, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    payload = payload.replace("</", "<\\/")
    guide_html = render_user_guide_html(guide_path)
    return (
        HTML_TEMPLATE
        .replace("__LIQUIDITY_DATA_JSON__", payload)
        .replace("__USER_GUIDE_HTML__", guide_html)
    )


def _load_cache(cache_path: Path) -> Dict[str, Any]:
    if cache_path.exists():
        try:
            return json.loads(cache_path.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def run_refresh(start_date: str, out_dir: Path, timeout: int = 30) -> Dict[str, Any]:
    """Fetch all public liquidity feeds with cache fallback, build dataset, and emit JSON/HTML/email outputs."""
    data_dir = out_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    cache_path = data_dir / "liquidity_data.json"
    raw_cache_path = data_dir / ".raw_cache.json"
    prev_raw = _load_cache(raw_cache_path)
    source_status: Dict[str, Dict[str, Any]] = {}

    def record(name: str, rows: Any, transport: str, status: str = "ok", date_fn: Any = None) -> None:
        count = len(rows) if rows else 0
        last_d = None
        if rows:
            try:
                last_d = date_fn(rows[-1]) if date_fn else (rows[-1]["date"] if isinstance(rows[-1], dict) else rows[-1][0])
            except Exception:
                last_d = None
        source_status[name] = {"status": status, "count": count, "last_date": last_d, "transport": transport}

    # 1. FRED series with polite concurrency (max 4 workers avoids HTTP/2 err 92)
    fred: Dict[str, List[Tuple[str, float]]] = {}
    prev_fred = prev_raw.get("fred", {})
    fred_ok, fred_fb = 0, 0
    fred_last_date = None
    fred_transport = "curl/http1.1"
    print(f"[1/8] Fetching {len(FRED_SERIES)} FRED series (max 4 concurrent)...", flush=True)

    def _get_fred(sid: str) -> Tuple[str, Optional[List[Tuple[str, float]]], str, str]:
        try:
            rows, tr = fetch_fred_series(sid, start_date=start_date, timeout=timeout)
            return sid, rows, tr, "ok"
        except Exception as exc:
            if sid in prev_fred and prev_fred[sid]:
                return sid, [tuple(x) for x in prev_fred[sid]], "cache", "cached_fallback"
            print(f"  [WARN] FRED {sid}: {exc}", file=sys.stderr, flush=True)
            return sid, [], "error", "error"

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        for sid, rows, tr, st in ex.map(_get_fred, list(FRED_SERIES.keys())):
            fred[sid] = rows or []
            if st == "ok":
                fred_ok += 1
                fred_transport = tr
                if rows and (not fred_last_date or rows[-1][0] > fred_last_date):
                    fred_last_date = rows[-1][0]
            elif st == "cached_fallback":
                fred_fb += 1
    source_status["FRED (41 series)"] = {
        "status": "ok" if fred_ok >= 35 else ("cached_fallback" if fred_ok + fred_fb >= 30 else "error"),
        "count": fred_ok + fred_fb,
        "last_date": fred_last_date,
        "transport": fred_transport,
    }
    print(f"      FRED: {fred_ok}/{len(FRED_SERIES)} live, {fred_fb} cached", flush=True)

    # 2. NY Fed Markets Data API
    print("[2/8] Fetching NY Fed Markets API (SOFR/TGCR/BGCR/EFFR/SRF/RRP/SOMA/PD)...", flush=True)
    def _try_feed(key: str, fn: Any, cache_key: str, label: str, date_fn: Any = None, default: Any = None) -> Any:
        try:
            res, tr = fn()
            record(label, res, tr, "ok", date_fn)
            return res
        except Exception as exc:
            print(f"  [WARN] {label}: {exc}", file=sys.stderr, flush=True)
            cached = prev_raw.get(cache_key)
            if cached:
                record(label, cached, "cache", "cached_fallback", date_fn)
                return cached
            record(label, [], "error", "error", date_fn)
            return default if default is not None else []

    sofr_rows = _try_feed("sofr", lambda: fetch_nyfed_rates("secured", "sofr", "2018-04-01"), "sofr_rows", "NY Fed SOFR")
    tgcr_rows = _try_feed("tgcr", lambda: fetch_nyfed_rates("secured", "tgcr", "2018-04-01"), "tgcr_rows", "NY Fed TGCR")
    bgcr_rows = _try_feed("bgcr", lambda: fetch_nyfed_rates("secured", "bgcr", "2018-04-01"), "bgcr_rows", "NY Fed BGCR")
    effr_rows = _try_feed("effr", lambda: fetch_nyfed_rates("unsecured", "effr", "2016-03-01"), "effr_rows", "NY Fed EFFR")
    srf_rows = _try_feed("srf", fetch_nyfed_srf, "srf_rows", "NY Fed SRF/Repo")
    rrp_ops = _try_feed("rrp", fetch_nyfed_rrp, "rrp_ops", "NY Fed ON RRP")
    soma_rows = _try_feed("soma", fetch_nyfed_soma, "soma_rows", "NY Fed SOMA")
    pd_pos = _try_feed("pd_pos", lambda: fetch_nyfed_pd("PDPOSGST-TOT"), "pd_pos", "NY Fed PD UST Pos")
    pd_fails = _try_feed("pd_fails", lambda: fetch_nyfed_pd("PDFTD-USTET"), "pd_fails", "NY Fed PD Fails")
    pd_repo = _try_feed("pd_repo", lambda: fetch_nyfed_pd("PDSORA-UTSETTOT"), "pd_repo", "NY Fed PD Repo")

    # 3. U.S. Treasury DTS Daily TGA
    print("[3/8] Fetching U.S. Treasury Fiscal Data API (Daily TGA)...", flush=True)
    tga_daily = _try_feed("tga", fetch_treasury_tga, "tga_daily", "US Treasury DTS (TGA)")

    # 4. OFR Financial Stress Index + STFM Repo/MMF
    print("[4/8] Fetching OFR Financial Stress Index & STFM Repo/MMF API...", flush=True)
    ofr_fsi = _try_feed("ofr_fsi", fetch_ofr_fsi, "ofr_fsi", "OFR FSI")
    ofr_stfm: Dict[str, List[Tuple[str, float]]] = {}
    prev_stfm = prev_raw.get("ofr_stfm", {})
    ofr_ok = 0
    ofr_last_d = None
    for mnem, alias in OFR_STFM_SERIES.items():
        try:
            s_rows, _ = fetch_ofr_stfm_series(mnem, "2018-05-01")
            ofr_stfm[alias] = s_rows
            ofr_ok += 1
            if s_rows and (not ofr_last_d or s_rows[-1][0] > ofr_last_d):
                ofr_last_d = s_rows[-1][0]
        except Exception as exc:
            print(f"  [WARN] OFR {mnem}: {exc}", file=sys.stderr, flush=True)
            ofr_stfm[alias] = [tuple(x) for x in prev_stfm.get(alias, [])]
    source_status["OFR STFM (10 series)"] = {
        "status": "ok" if ofr_ok >= 8 else ("cached_fallback" if ofr_ok > 0 else "error"),
        "count": ofr_ok,
        "last_date": ofr_last_d,
        "transport": "curl/http2",
    }

    # 5. Global Broad Money & BoE Reserves
    print("[5/8] Fetching Global G5 M2/M3/M4 (ECB, BoJ, BoE, China PBOC)...", flush=True)
    ecb_m3 = _try_feed("ecb_m3", fetch_ecb_m3, "ecb_m3", "ECB Data API (M3)")
    boj_m2 = _try_feed("boj_m2", fetch_boj_m2, "boj_m2", "BoJ API (M2)")
    boe_m4, boe_res = [], []
    try:
        boe_m4, boe_res, boe_tr = fetch_boe_iadb()
        record("BoE IADB (M4 + Res)", boe_m4, boe_tr, "ok")
    except Exception as exc:
        print(f"  [WARN] BoE IADB: {exc}", file=sys.stderr, flush=True)
        boe_m4 = [tuple(x) for x in prev_raw.get("boe_m4", [])]
        boe_res = [tuple(x) for x in prev_raw.get("boe_res", [])]
        record("BoE IADB (M4 + Res)", boe_m4, "cache", "cached_fallback" if boe_m4 else "error")
    cn_m2 = _try_feed("cn_m2", fetch_china_m2, "cn_m2", "China M2/M1 (PBOC)")

    # 6. Yahoo Finance v8 (Vol, FX, Assets, ETF Depth)
    print("[6/8] Fetching Yahoo Finance (MOVE, VIX, VIX3M, DXY, SPX, GLD, BTC, SPY, TLT, HYG)...", flush=True)
    yahoo: Dict[str, List[Dict[str, Any]]] = {}
    prev_y = prev_raw.get("yahoo", {})
    y_ok = 0
    y_last_d = None
    for alias, (sym, rng) in YAHOO_SYMBOLS.items():
        try:
            y_rows, _ = fetch_yahoo_ohlcv(sym, rng)
            yahoo[alias] = y_rows
            y_ok += 1
            if y_rows and (not y_last_d or y_rows[-1]["date"] > y_last_d):
                y_last_d = y_rows[-1]["date"]
        except Exception as exc:
            print(f"  [WARN] Yahoo {alias} ({sym}): {exc}", file=sys.stderr, flush=True)
            yahoo[alias] = prev_y.get(alias, [])
    source_status["Yahoo Finance (10 tickers)"] = {
        "status": "ok" if y_ok >= 8 else ("cached_fallback" if y_ok > 0 else "error"),
        "count": y_ok,
        "last_date": y_last_d,
        "transport": "curl/http2",
    }

    # 7. DefiLlama Stablecoins
    print("[7/8] Fetching DefiLlama Global Stablecoins...", flush=True)
    stables = _try_feed("stables", fetch_defillama_stablecoins, "stables", "DefiLlama Stablecoins")

    # Persist lightweight raw cache (ignored in git if desired, or helpful for offline reruns)
    try:
        raw_cache_path.write_text(json.dumps({
            "fred": fred, "sofr_rows": sofr_rows, "tgcr_rows": tgcr_rows, "bgcr_rows": bgcr_rows,
            "effr_rows": effr_rows, "srf_rows": srf_rows, "rrp_ops": rrp_ops, "soma_rows": soma_rows,
            "pd_pos": pd_pos, "pd_fails": pd_fails, "pd_repo": pd_repo, "tga_daily": tga_daily,
            "ofr_fsi": ofr_fsi, "ofr_stfm": ofr_stfm, "ecb_m3": ecb_m3, "boj_m2": boj_m2,
            "boe_m4": boe_m4, "boe_res": boe_res, "cn_m2": cn_m2, "yahoo": yahoo, "stables": stables,
        }), encoding="utf-8")
    except Exception:
        pass

    # 8. Build causal composite dataset, HTML dashboards, and email digest
    print("[8/8] Computing causal 5-pillar scores & rendering HTML dashboard...", flush=True)
    dataset = build_dataset(
        fred=fred, sofr_rows=sofr_rows, tgcr_rows=tgcr_rows, bgcr_rows=bgcr_rows, effr_rows=effr_rows,
        srf_rows=srf_rows, rrp_ops=rrp_ops, soma_rows=soma_rows, pd_pos=pd_pos, pd_fails=pd_fails,
        pd_repo=pd_repo, tga_daily=tga_daily, ofr_fsi=ofr_fsi, ofr_stfm=ofr_stfm,
        ecb_m3=ecb_m3, boj_m2=boj_m2, boe_m4=boe_m4, boe_res=boe_res, cn_m2=cn_m2,
        yahoo=yahoo, stables=stables, source_status=source_status,
    )

    json_text = json.dumps(dataset, indent=2, ensure_ascii=False, allow_nan=False)
    cache_path.write_text(json_text, encoding="utf-8")

    email_html = render_weekly_email_html(dataset)
    (data_dir / "weekly_email.html").write_text(email_html, encoding="utf-8")

    html_out = render_html(dataset)
    (out_dir / "index.html").write_text(html_out, encoding="utf-8")
    (out_dir / "market_liquidity_dashboard.html").write_text(html_out, encoding="utf-8")

    c = dataset["composite"]
    k = dataset["kpis"]
    print(
        f"[OK] Refreshed {dataset['meta']['generated_at_hkt']} | "
        f"Score: {c['overall_score']}/100 ({c['overall_regime']['label']}) | "
        f"Fed NL: ${k['fed_netliq_t']}T | Res/GDP: {k['res_gdp_pct']}% | "
        f"SOFR-IORB: {k['sofr_iorb_bps']} bps | G5 M2: ${k['g5_m2_t']}T ({k['g5_m2_yoy']}% YoY) | "
        f"MOVE: {k['move']} | OFR FSI: {k['ofr_fsi']}",
        flush=True,
    )
    return dataset


def serve_dashboard(out_dir: Path, start_date: str, timeout: int, host: str = "127.0.0.1", port: int = 8765) -> int:
    lock = threading.Lock()
    state_ref: Dict[str, Any] = {"running": False, "last_refresh": None}

    class Handler(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, directory=str(out_dir), **kwargs)

        def log_message(self, format: str, *args: Any) -> None:
            sys.stderr.write(f"[serve] {self.address_string()} - {format % args}\n")

        def _send_json(self, code: int, obj: Dict[str, Any]) -> None:
            body = json.dumps(obj, ensure_ascii=False, allow_nan=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path.split("?", 1)[0] == "/api/status":
                self._send_json(200, {"local_refresh_server": True, **state_ref})
                return
            super().do_GET()

        def do_POST(self) -> None:
            if self.path.split("?", 1)[0] != "/api/refresh":
                self._send_json(404, {"ok": False, "error": "Not found"})
                return
            if not lock.acquire(blocking=False):
                self._send_json(409, {"ok": False, "error": "Refresh already in progress"})
                return
            try:
                state_ref["running"] = True
                ds = run_refresh(start_date=start_date, out_dir=out_dir, timeout=timeout)
                state_ref["last_refresh"] = ds["meta"]["generated_at_hkt"]
                self._send_json(200, {"ok": True, "dataset": ds})
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            finally:
                state_ref["running"] = False
                lock.release()

    srv = http.server.ThreadingHTTPServer((host, port), Handler)
    print(f"Serving Market Liquidity Monitor on http://{host}:{port}/ (Ctrl+C to stop)", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nServer stopped.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Market Liquidity Monitor — Zero-dependency pipeline & HTML builder")
    parser.add_argument("--start-date", default=START_DATE, help="History start date (default: 2006-01-01)")
    parser.add_argument("--out-dir", default=".", help="Output directory (default: current directory)")
    parser.add_argument("--timeout", type=int, default=30, help="HTTP request timeout in seconds")
    parser.add_argument("--rebuild-only", action="store_true", help="Rebuild HTML/email from existing data/liquidity_data.json")
    parser.add_argument("--serve", action="store_true", help="Run local HTTP server with /api/refresh endpoint")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host for --serve")
    parser.add_argument("--port", type=int, default=8765, help="Bind port for --serve")
    args = parser.parse_args()

    out_dir = Path(args.out_dir).resolve()
    if args.serve:
        if not (out_dir / "index.html").exists():
            run_refresh(args.start_date, out_dir, args.timeout)
        return serve_dashboard(out_dir, args.start_date, args.timeout, args.host, args.port)

    if args.rebuild_only:
        data_path = out_dir / "data" / "liquidity_data.json"
        if not data_path.exists():
            print(f"[ERR] Missing {data_path}", file=sys.stderr)
            return 1
        ds = json.loads(data_path.read_text(encoding="utf-8"))
        ds["observations"] = build_key_observations(ds)
        data_path.write_text(json.dumps(ds, indent=2, ensure_ascii=False, allow_nan=False), encoding="utf-8")
        (out_dir / "data" / "weekly_email.html").write_text(render_weekly_email_html(ds), encoding="utf-8")
        html_out = render_html(ds)
        (out_dir / "index.html").write_text(html_out, encoding="utf-8")
        (out_dir / "market_liquidity_dashboard.html").write_text(html_out, encoding="utf-8")
        print("[OK] Rebuilt observations, JSON, HTML & email from existing liquidity_data.json")
        return 0

    run_refresh(args.start_date, out_dir, args.timeout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
