"""
🎯 Laatuyhtiöt Alennuksessa - Osakeskanneri (Streamlit Web & Mobile App)
Dynaamiset markkinat: S&P 500 + Pohjoismaat (Suomi, Ruotsi, Tanska, Norja)
33.3% Synteesipisteytys (Fwd P/E 27 + ROE + Omistajapalautus TTM)
UUTTA: Interaktiivinen AI-Yhteenveto valitusta osakkeesta:
- 3v toteutuneet talousluvut
- 2v konsensusennusteet
- Vahvuudet, heikkoudet ja sijoituspäätelmät
"""

import sys
import io
import os
import math
import time
import random
from datetime import datetime
import concurrent.futures
import requests
import pandas as pd
import yfinance as yf
import streamlit as st

# Skannauksen vakaus- ja rinnakkaisuusparametrit
MAX_WORKERS_PRIMARY = 5
MAX_WORKERS_RETRY = 2
RETRY_COOLDOWN_SECONDS = 2.5
ATH_BATCH_CHUNK_SIZE = 100
MAX_CACHEABLE_FAILURE_RATIO = 0.10

STRING_DISPLAY_COLUMNS = ['Fwd P/E 27', 'Fwd P/E 28', 'ROE (%)', 'Liikevoitto-%', 'Velka/OmaP (%)']

DEFAULT_GEMINI_MODEL = "gemini-4-hydrogen"
FALLBACK_GEMINI_MODEL = "gemini-3.5-flash-lite"
GEMINI_MODELS = {
    "gemini-4-hydrogen": "Gemini 4 Hydrogen (Suositus – ilmainen & maksullinen)",
    "gemini-3.5-flash-lite": "Gemini 3.5 Flash-Lite (Kevyin & nopein – ilmainen)",
    "gemini-4-neon": "Gemini 4 Neon (Maksullinen – syvempi analyysi)",
    "gemini-4-carbon": "Gemini 4 Carbon (Maksullinen – syvin päättely)",
}

DEFAULT_THINKING_LEVEL = "low"
THINKING_LEVELS = {
    "low": "Nopea (low – suositus)",
    "medium": "Tasapainoinen (medium)",
    "high": "Syvällinen (high – hitaampi)",
}

FALLBACK_SP500 = [
    "AAPL", "MSFT", "GOOGL", "AMZN", "META", "NVDA", "ADBE", "NKE", "SBUX", "LULU",
    "V", "MA", "COST", "CRM", "INTU", "QCOM", "UNH", "ZTS", "DVA", "AMP",
    "DECK", "CF", "CLX", "BMY", "ALL"
]

FALLBACK_NORDICS = {
    "Suomi": ["NESTE.HE", "KNEBV.HE", "UPM.HE", "SAMPO.HE", "WRT1V.HE", "METSO.HE", "KESKOB.HE", "ELISA.HE", "VALMT.HE", "ORNBV.HE", "NOKIA.HE", "TIETO.HE", "HUH1V.HE", "MANTA.HE", "KCR.HE", "NDA-FI.HE", "HARVIA.HE", "QTCOM.HE", "REG1V.HE", "KEMPOWR.HE", "MEKKO.HE", "PUUILO.HE", "TOKMAN.HE", "OLVAS.HE"],
    "Ruotsi": ["ATCO-A.ST", "INVE-B.ST", "NIBE-B.ST", "ASSA-B.ST", "HEXA-B.ST", "EVO.ST", "SAND.ST", "VOLV-B.ST", "EPI-A.ST", "ALFA.ST", "HM-B.ST", "AZN.ST", "SWED-A.ST", "THULE.ST", "INDT.ST", "LATO-B.ST"],
    "Tanska": ["NOVO-B.CO", "DSV.CO", "COLO-B.CO", "ORSTED.CO", "DEMANT.CO", "VWS.CO", "PNDORA.CO", "ISS.CO"],
    "Norja": ["EQNR.OL", "KOG.OL", "TOM.OL", "MOWI.OL", "DNB.OL", "YAR.OL", "TEL.OL", "BOUV.OL"]
}


class _UncacheableScanResult(Exception):
    """Estää vajaan tai varalistalla tehdyn skannauksen lukittumisen välimuistiin."""
    def __init__(self, records, stats):
        super().__init__("Uncacheable scan result")
        self.records = records
        self.stats = stats


# -------------------------------------------------------------
# 1. DYNAAMISET TICKER-HAUT (EI LUKITSE VARALISTAA VÄLIMUISTIIN)
# -------------------------------------------------------------

@st.cache_data(ttl=86400, show_spinner=False)
def _fetch_sp500_tickers_live():
    """Hakee S&P 500 -osakkeet dynaamisesti Wikipediasta. Nostaa virheen epäonnistuessa."""
    r = requests.get(
        'https://en.wikipedia.org/wiki/List_of_S%26P_500_companies',
        headers={'User-Agent': 'Mozilla/5.0'},
        timeout=15
    )
    r.raise_for_status()
    tables = pd.read_html(io.StringIO(r.text))
    symbols = (
        tables[0]['Symbol']
        .dropna()
        .astype(str)
        .str.strip()
        .str.replace('.', '-', regex=False)
        .tolist()
    )
    symbols = list(dict.fromkeys(s for s in symbols if s))
    if not symbols:
        raise ValueError("S&P 500 ticker-lista on tyhjä")
    return symbols


def fetch_sp500_tickers():
    """Palauttaa (tickers, used_fallback). Varalistaa ei tallenneta välimuistiin."""
    try:
        return list(_fetch_sp500_tickers_live()), False
    except Exception:
        return list(FALLBACK_SP500), True


@st.cache_data(ttl=86400, show_spinner=False)
def _fetch_nordic_tickers_live():
    """Hakee Pohjoismaiden pörssilistat dynaamisesti avoimesta pörssidatasta. Nostaa virheen epäonnistuessa."""
    url = 'https://raw.githubusercontent.com/alvarobartt/investpy/master/investpy/resources/stocks.csv'
    r = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=15)
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))

    # Suomi (.HE)
    fi = df[df['country'] == 'finland']['symbol'].dropna().apply(lambda s: f"{str(s).strip().upper()}.HE").tolist()

    # Ruotsi (.ST)
    def clean_swe(s):
        s = str(s).strip()
        if len(s) > 1 and s[-1] in ['a', 'b']:
            return f"{s[:-1].upper()}-{s[-1].upper()}.ST"
        return f"{s.upper()}.ST"
    se = df[df['country'] == 'sweden']['symbol'].dropna().apply(clean_swe).tolist()

    # Tanska (.CO)
    def clean_dk(s):
        s = str(s).strip()
        if len(s) > 1 and s[-1] in ['a', 'b']:
            return f"{s[:-1].upper()}-{s[-1].upper()}.CO"
        return f"{s.upper()}.CO"
    dk = df[df['country'] == 'denmark']['symbol'].dropna().apply(clean_dk).tolist()

    # Norja (.OL)
    no = df[df['country'] == 'norway']['symbol'].dropna().apply(lambda s: f"{str(s).strip().upper()}.OL").tolist()

    nordics = {
        "Suomi": list(dict.fromkeys(fi)),
        "Ruotsi": list(dict.fromkeys(se)),
        "Tanska": list(dict.fromkeys(dk)),
        "Norja": list(dict.fromkeys(no)),
    }
    if not any(nordics.values()):
        raise ValueError("Pohjoismaiden ticker-lista on tyhjä")
    return nordics


def fetch_nordic_tickers():
    """Palauttaa (nordics_dict, used_fallback). Varalistaa ei tallenneta välimuistiin."""
    try:
        live = _fetch_nordic_tickers_live()
        return {k: list(v) for k, v in live.items()}, False
    except Exception:
        return {k: list(v) for k, v in FALLBACK_NORDICS.items()}, True


# -------------------------------------------------------------
# 2. FUNDAMENTTIEN JA DIPPILUKUJEN ANALYYSI (RETRY + BATCH ATH)
# -------------------------------------------------------------

def _is_rate_limit_error(exc):
    """Tunnistaa Yahoo Financen rate limit -virheet."""
    name = type(exc).__name__.lower()
    msg = str(exc).lower()
    return (
        "ratelimit" in name
        or "429" in msg
        or "too many requests" in msg
        or "rate limit" in msg
    )


def batch_fetch_ath_highs(symbols, chunk_size=ATH_BATCH_CHUNK_SIZE):
    """Hakee 5 vuoden huippukurssit (ATH) erissä kuukausidatasta ylimääräisten API-kutsujen välttämiseksi."""
    unique_syms = list(dict.fromkeys(symbols))
    if not unique_syms:
        return {}

    ath_map = {}
    for start_idx in range(0, len(unique_syms), chunk_size):
        chunk = unique_syms[start_idx:start_idx + chunk_size]
        df = None
        for attempt in range(2):
            try:
                df = yf.download(
                    chunk,
                    period="5y",
                    interval="1mo",
                    group_by="ticker",
                    auto_adjust=True,
                    threads=False,
                    progress=False,
                    timeout=15,
                )
                break
            except Exception as exc:
                if attempt == 0 and _is_rate_limit_error(exc):
                    time.sleep(1.5 + random.uniform(0.2, 0.6))
                else:
                    df = None
                    break

        if df is not None and not df.empty:
            if isinstance(df.columns, pd.MultiIndex):
                level0 = set(df.columns.get_level_values(0))
                for sym in chunk:
                    if sym in level0:
                        try:
                            sub = df[sym]
                            if 'High' in sub.columns:
                                highs = pd.to_numeric(sub['High'], errors='coerce').dropna()
                                if not highs.empty:
                                    val = float(highs.max())
                                    if math.isfinite(val) and val > 0:
                                        ath_map[sym] = val
                        except Exception:
                            continue
            elif len(chunk) == 1 and 'High' in df.columns:
                try:
                    highs = pd.to_numeric(df['High'], errors='coerce').dropna()
                    if not highs.empty:
                        val = float(highs.max())
                        if math.isfinite(val) and val > 0:
                            ath_map[chunk[0]] = val
                except Exception:
                    pass

        if start_idx + chunk_size < len(unique_syms):
            time.sleep(0.2)

    return ath_map


def _fetch_ticker_info_with_retry(sym, max_retries=3):
    """Hakee yhtiön info-sanakirjan uudelleenyrityksellä ja eksponentiaalisella viiveellä."""
    price_keys = ('currentPrice', 'regularMarketPrice', 'previousClose', 'regularMarketPreviousClose')
    last_status = "no_data"

    for attempt in range(max_retries + 1):
        try:
            t = yf.Ticker(sym)
            info = t.info
            if isinstance(info, dict) and any(info.get(k) for k in price_keys):
                return t, info, "ok"

            # Tyhjä/vajaa vastaus voi olla joko delistattu symboli tai ohimenevä rajoitus; varmistetaan kerran.
            last_status = "no_data"
            if attempt < 1:
                time.sleep(0.5 + random.uniform(0.1, 0.3))
                continue
            return t, info if isinstance(info, dict) else {}, "no_data"
        except Exception as exc:
            is_rl = _is_rate_limit_error(exc)
            last_status = "rate_limited" if is_rl else "error"
            if attempt < max_retries:
                base_delay = (1.5 if is_rl else 0.6) * (2 ** attempt)
                time.sleep(base_delay + random.uniform(0.15, 0.5))
            else:
                return None, None, last_status

    return None, None, last_status


def analyze_ticker(sym, region, ath_map=None):
    """Analysoi yksittäisen osakkeen fundamentit. Palauttaa (record_dict | None, status)."""
    t, i, status = _fetch_ticker_info_with_retry(sym)
    if status != "ok" or not i:
        return None, status

    try:
        price = (
            i.get('currentPrice')
            or i.get('regularMarketPrice')
            or i.get('previousClose')
            or i.get('regularMarketPreviousClose')
        )
        high52 = i.get('fiftyTwoWeekHigh')
        market_cap = i.get('marketCap')

        if not price or price <= 0 or not high52 or high52 <= 0:
            return None, "no_data"

        # 52v Dippi
        d52 = round(((price - high52) / high52) * 100, 1)

        # ATH Dippi (käytetään ensisijaisesti erähaettua 5v huippua)
        ath = None
        if ath_map is not None:
            ath = ath_map.get(sym)
        else:
            try:
                hist = t.history(period="5y")
                if hist is not None and not hist.empty and 'High' in hist.columns:
                    h_max = float(hist['High'].max())
                    if math.isfinite(h_max) and h_max > 0:
                        ath = h_max
            except Exception:
                ath = None

        ath = max(v for v in (ath, high52, price) if v is not None and v > 0)
        d_ath = round(((price - ath) / ath) * 100, 1)

        # Laatumittarit
        roe = i.get('returnOnEquity')
        roe_val = round(roe * 100, 1) if roe is not None else None
        op_margin = i.get('operatingMargins')
        op_margin_val = round(op_margin * 100, 1) if op_margin is not None else None
        debt_eq = i.get('debtToEquity')

        # Forward P/E 2027 ja 2028
        pe27, pe28 = None, None
        try:
            ee = t.earnings_estimate
            if ee is not None and not ee.empty and '+1y' in ee.index:
                eps27 = float(ee.loc['+1y', 'avg'])
                growth = float(ee.loc['+1y', 'growth']) if ('growth' in ee.columns and pd.notna(ee.loc['+1y', 'growth'])) else None
                if not growth or growth == 0:
                    growth = float(i.get('earningsGrowth') or 0.09)
                if eps27 > 0:
                    pe27 = round(price / eps27, 1)
                    eps28 = eps27 * (1 + growth)
                    if eps28 > 0:
                        pe28 = round(price / eps28, 1)
        except Exception:
            pass

        if pe27 is None and i.get('forwardPE'):
            pe27 = round(i.get('forwardPE'), 1)

        # Omistajapalautus TTM (Osingot + Omien osakkeiden ostot)
        div_y, bb_y, tot_yield = 0.0, 0.0, 0.0
        if market_cap and market_cap > 0:
            try:
                cf = t.cashflow
                if cf is not None and not cf.empty:
                    dp = 0.0
                    for k in ['Cash Dividends Paid', 'Common Stock Dividend Paid']:
                        if k in cf.index:
                            v = cf.loc[k].dropna()
                            if not v.empty:
                                dp = abs(float(v.iloc[0]))
                                break
                    bp = 0.0
                    for k in ['Repurchase Of Capital Stock', 'Common Stock Payments']:
                        if k in cf.index:
                            v = cf.loc[k].dropna()
                            if not v.empty:
                                bp = abs(float(v.iloc[0]))
                                break
                    div_y = round((dp / market_cap) * 100, 2)
                    bb_y = round((bp / market_cap) * 100, 2)
                    tot_yield = round(div_y + bb_y, 2)
            except Exception:
                pass

        name = i.get('shortName') or i.get('longName') or sym
        currency = i.get('currency', '')

        return {
            "Symboli": sym,
            "Nimi": name.strip()[:24],
            "Alue": region,
            "Hinta": f"{round(price, 2)} {currency}",
            "Market Cap (M€/$)": round(market_cap / 1_000_000, 0) if market_cap else 0,
            "ATH Dippi (%)": d_ath,
            "52v Dippi (%)": d52,
            "Fwd P/E 27": str(pe27) if pe27 else "-",
            "Fwd P/E 28": str(pe28) if pe28 else "-",
            "Osinko TTM (%)": div_y,
            "Buyback TTM (%)": bb_y,
            "Omistajille TTM (%)": tot_yield,
            "ROE (%)": str(roe_val) if roe_val is not None else "-",
            "Liikevoitto-%": str(op_margin_val) if op_margin_val is not None else "-",
            "Velka/OmaP (%)": str(round(debt_eq, 1)) if debt_eq is not None else "-",
            "_pe27": pe27,
            "_roe": roe_val,
            "_yield": tot_yield,
            "_mcap": market_cap or 0
        }, "ok"
    except Exception as exc:
        return None, "rate_limited" if _is_rate_limit_error(exc) else "error"


# -------------------------------------------------------------
# 3. MARKKINAKOHTAINEN VÄLIMUISTITETTU SKANNAUS + PISTEYTYS
# -------------------------------------------------------------

def _get_market_tickers(region):
    """Hakee yksittäisen markkinan ticker-listan sekä tiedon käytettiinkö varalistaa."""
    if region == "USA (S&P 500)":
        return fetch_sp500_tickers()
    nordics, used_fallback = fetch_nordic_tickers()
    return nordics.get(region, []), used_fallback


def _execute_market_scan(region, tickers, used_fallback=False):
    """Suorittaa yhden markkinan skannauksen maltillisella rinnakkaisuudella + jäähdyttelykierroksella."""
    unique_tickers = list(dict.fromkeys(tickers))
    ath_map = batch_fetch_ath_highs(unique_tickers)

    results_by_sym = {}
    no_data_syms = set()
    retry_syms = []

    # Kierros 1: maltillinen rinnakkaisuus
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS_PRIMARY) as executor:
        future_map = {executor.submit(analyze_ticker, s, region, ath_map): s for s in unique_tickers}
        for future in concurrent.futures.as_completed(future_map):
            sym = future_map[future]
            try:
                res, status = future.result()
            except Exception:
                retry_syms.append(sym)
                continue

            if status == "ok" and res:
                results_by_sym[sym] = res
            elif status == "no_data":
                no_data_syms.add(sym)
            else:
                retry_syms.append(sym)

    # Kierros 2: jäähdyttely + uudelleenyritys vain ohimeneville virheille / rate limiteille
    still_rate_limited = set()
    still_error = set()
    recovered_count = 0

    if retry_syms:
        time.sleep(RETRY_COOLDOWN_SECONDS)
        with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS_RETRY) as executor:
            future_map = {executor.submit(analyze_ticker, s, region, ath_map): s for s in retry_syms}
            for future in concurrent.futures.as_completed(future_map):
                sym = future_map[future]
                try:
                    res, status = future.result()
                except Exception as exc:
                    if _is_rate_limit_error(exc):
                        still_rate_limited.add(sym)
                    else:
                        still_error.add(sym)
                    continue

                if status == "ok" and res:
                    results_by_sym[sym] = res
                    recovered_count += 1
                elif status == "no_data":
                    no_data_syms.add(sym)
                elif status == "rate_limited":
                    still_rate_limited.add(sym)
                else:
                    still_error.add(sym)

    # Säilytetään deterministinen järjestys
    records = [results_by_sym[s] for s in unique_tickers if s in results_by_sym]
    stats = {
        "region": region,
        "targets": len(unique_tickers),
        "analyzed": len(records),
        "no_data": len(no_data_syms),
        "rate_limited": len(still_rate_limited),
        "errors": len(still_error),
        "retried": len(retry_syms),
        "recovered_on_retry": recovered_count,
        "used_fallback_list": used_fallback,
        "cached": True,
    }
    return records, stats


@st.cache_data(ttl=21600, show_spinner=False)
def _scan_single_market_cached(region):
    """Välimuistittaa yksittäisen markkinan tulokset 6 tunniksi, jos skannaus onnistui luotettavasti."""
    tickers, used_fallback = _get_market_tickers(region)
    records, stats = _execute_market_scan(region, tickers, used_fallback=used_fallback)

    failed_count = stats["rate_limited"] + stats["errors"]
    failure_ratio = failed_count / stats["targets"] if stats["targets"] > 0 else 0.0

    # Ei lukita välimuistiin varalistalla tehtyä, tyhjää tai pahasti rajoitettua ajoa
    if used_fallback or (stats["targets"] > 0 and stats["analyzed"] == 0) or failure_ratio >= MAX_CACHEABLE_FAILURE_RATIO:
        stats["cached"] = False
        raise _UncacheableScanResult(records, stats)

    return records, stats


def scan_single_market(region):
    """Hakee yksittäisen markkinan yhtiöt. Vajaita ajoja ei tallenneta välimuistiin."""
    try:
        return _scan_single_market_cached(region)
    except _UncacheableScanResult as uncached:
        return uncached.records, uncached.stats


def build_scored_dataframe(records):
    """Laskee synteesipisteet (33.3% Fwd P/E 27 + 33.3% ROE + 33.3% Omistajapalautus) ja muotoilee taulukon."""
    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)

    def pe_to_score(v):
        try:
            val = float(v)
            return 1.0 / val if 0 < val < 80 else 0.0
        except Exception:
            return 0.0

    df['_pe_s'] = df['_pe27'].apply(pe_to_score).rank(pct=True) * 100
    df['_roe_s'] = df['_roe'].apply(lambda v: max(float(v), 0) if pd.notna(v) and v != '-' else 0).rank(pct=True) * 100
    df['_yd_s'] = df['_yield'].apply(lambda v: max(float(v), 0) if pd.notna(v) and v != '-' else 0).rank(pct=True) * 100

    df['Synteesi (0-100)'] = (0.3333 * df['_pe_s'] + 0.3333 * df['_roe_s'] + 0.3334 * df['_yd_s']).round(1)

    drop_cols = [c for c in ['_pe27', '_roe', '_yield', '_mcap', '_pe_s', '_roe_s', '_yd_s'] if c in df.columns]
    df = df.drop(columns=drop_cols).sort_values(by=["Synteesi (0-100)", "Symboli"], ascending=[False, True]).reset_index(drop=True)

    # Varmistetaan että kaikki tekstisarakkeet ovat puhtaita stringejä PyArrow-virheiden estämiseksi
    for col in STRING_DISPLAY_COLUMNS:
        if col in df.columns:
            df[col] = df[col].astype(str)

    return df


def run_cached_scan(selected_regions):
    """Yhdistää valittujen markkinoiden välimuistitetut tulokset ilman että liukusäätimet käynnistävät uutta skannausta."""
    normalized_regions = tuple(sorted(dict.fromkeys(selected_regions)))
    all_records = []
    seen_symbols = set()
    per_market_stats = []

    for region in normalized_regions:
        records, stats = scan_single_market(region)
        per_market_stats.append(stats)
        for rec in records:
            sym = rec.get("Symboli")
            if sym not in seen_symbols:
                seen_symbols.add(sym)
                all_records.append(rec)

    summary = {
        "total_targets": sum(s["targets"] for s in per_market_stats),
        "total_analyzed": len(all_records),
        "total_no_data": sum(s["no_data"] for s in per_market_stats),
        "total_rate_limited": sum(s["rate_limited"] for s in per_market_stats),
        "total_errors": sum(s["errors"] for s in per_market_stats),
        "total_recovered": sum(s["recovered_on_retry"] for s in per_market_stats),
        "used_fallback_list": any(s["used_fallback_list"] for s in per_market_stats),
        "uncached_markets": [s["region"] for s in per_market_stats if not s["cached"]],
        "used_csv_fallback": False,
        "per_market": per_market_stats,
    }

    # Jos livehaku palauttaa vähän tuloksia (esim. rate limit), ladataan aiemmin tallennettu CSV
    if len(all_records) < 10 and os.path.exists("synteesi_sp500_nordic.csv"):
        try:
            cached_df = pd.read_csv("synteesi_sp500_nordic.csv")
            if 'Alue' in cached_df.columns and normalized_regions:
                cached_df = cached_df[cached_df['Alue'].isin(normalized_regions)].reset_index(drop=True)
            for col in STRING_DISPLAY_COLUMNS:
                if col in cached_df.columns:
                    cached_df[col] = cached_df[col].astype(str)
            summary["used_csv_fallback"] = True
            summary["total_analyzed"] = len(cached_df)
            return cached_df, summary
        except Exception:
            pass

    return build_scored_dataframe(all_records), summary

# -------------------------------------------------------------
# 4. YKSITYISKOHTAINEN TALOUSDATA JA AI-ANALYYSI
# -------------------------------------------------------------

@st.cache_data(ttl=7200, show_spinner=False)
def get_company_deep_dive(symbol, fallback_row=None):
    """Hakee 3 vuoden historiatiedot, 2 vuoden ennusteet ja yhtiön profiilin."""
    try:
        t = yf.Ticker(symbol)
        info = t.info or {}
        
        # Historiatiedot (3 viimeistä tilikautta)
        hist_data = []
        try:
            inc = t.income_stmt
            if inc is not None and not inc.empty:
                cols = [c for c in inc.columns][:3]
                cols.reverse()  # Vanhimmasta uusimpaan
                for c in cols:
                    year_str = str(c)[:4]
                    rev = inc.loc['Total Revenue', c] if 'Total Revenue' in inc.index else None
                    op_inc = inc.loc['Operating Income', c] if 'Operating Income' in inc.index else None
                    net_inc = inc.loc['Net Income Common Stockholders', c] if 'Net Income Common Stockholders' in inc.index else (inc.loc['Net Income', c] if 'Net Income' in inc.index else None)
                    eps = inc.loc['Diluted EPS', c] if 'Diluted EPS' in inc.index else None
                    
                    op_m = f"{round((op_inc / rev) * 100, 1)} %" if (rev and op_inc and rev > 0) else "-"
                    net_m = f"{round((net_inc / rev) * 100, 1)} %" if (rev and net_inc and rev > 0) else "-"
                    
                    hist_data.append({
                        "Vuosi": year_str,
                        "Liikevaihto (M)": f"{round(rev / 1_000_000, 1):,}" if rev else "-",
                        "Liikevoitto (M)": f"{round(op_inc / 1_000_000, 1):,}" if op_inc else "-",
                        "Nettotulos (M)": f"{round(net_inc / 1_000_000, 1):,}" if net_inc else "-",
                        "EPS": str(round(eps, 2)) if eps else "-",
                        "Liikevoitto-%": op_m,
                        "Nettomarginaali-%": net_m
                    })
        except Exception:
            pass
            
        df_hist = pd.DataFrame(hist_data)
        
        # Ennusteet (seuraavat 2 vuotta)
        est_data = []
        try:
            ee = t.earnings_estimate
            re = t.revenue_estimate
            periods = ['0y', '+1y']
            period_labels = ["Kuluva vuosi (Ennuste)", "Seuraava vuosi (+2v Ennuste)"]
            
            for p, label in zip(periods, period_labels):
                row = {"Jakso": label}
                if re is not None and not re.empty and p in re.index:
                    r_avg = re.loc[p, 'avg'] if 'avg' in re.columns else None
                    r_growth = re.loc[p, 'growth'] if 'growth' in re.columns else None
                    row["Liikevaihtoennuste (M)"] = f"{round(r_avg / 1_000_000, 1):,}" if r_avg else "-"
                    row["Liikevaihdon kasvu"] = f"{round(r_growth * 100, 1)}%" if (pd.notna(r_growth) and r_growth is not None) else "-"
                else:
                    row["Liikevaihtoennuste (M)"] = "-"
                    row["Liikevaihdon kasvu"] = "-"
                    
                if ee is not None and not ee.empty and p in ee.index:
                    e_avg = ee.loc[p, 'avg'] if 'avg' in ee.columns else None
                    e_growth = ee.loc[p, 'growth'] if 'growth' in ee.columns else None
                    row["EPS-ennuste"] = str(round(e_avg, 2)) if e_avg else "-"
                    row["EPS:n kasvu"] = f"{round(e_growth * 100, 1)}%" if (pd.notna(e_growth) and e_growth is not None) else "-"
                else:
                    row["EPS-ennuste"] = "-"
                    row["EPS:n kasvu"] = "-"
                    
                est_data.append(row)
        except Exception:
            pass
            
        df_est = pd.DataFrame(est_data)
        
        # Luodaan fallback-arvot jos info-kutsu on vajaa
        name = info.get('longName') or info.get('shortName') or (fallback_row['Nimi'] if fallback_row is not None else symbol)
        price = info.get('currentPrice') or info.get('regularMarketPrice') or (fallback_row['Hinta'] if fallback_row is not None else "-")
        currency = info.get('currency', '')
        
        return {
            "symbol": symbol,
            "name": name,
            "sector": info.get('sector', 'Toimiala ei saatavilla'),
            "industry": info.get('industry', 'Sektori ei saatavilla'),
            "summary": info.get('longBusinessSummary') or 'Yhtiö on pörssinoteerattu laatuyhtiö.',
            "price": price,
            "currency": currency,
            "market_cap": info.get('marketCap') or (fallback_row['Market Cap (M€/$)'] if fallback_row is not None else "-"),
            "pe": info.get('trailingPE') or "-",
            "fwd_pe": info.get('forwardPE') or (fallback_row['Fwd P/E 27'] if fallback_row is not None else "-"),
            "fwd_pe28": fallback_row['Fwd P/E 28'] if fallback_row is not None else "-",
            "peg": info.get('pegRatio') or "-",
            "roe": info.get('returnOnEquity') or (float(fallback_row['ROE (%)'])/100 if fallback_row is not None and fallback_row['ROE (%)'] != '-' else None),
            "debt_to_equity": info.get('debtToEquity') or (fallback_row['Velka/OmaP (%)'] if fallback_row is not None else "-"),
            "dividend_yield": info.get('dividendYield') or (float(fallback_row['Osinko TTM (%)'])/100 if fallback_row is not None and 'Osinko TTM (%)' in fallback_row else None),
            "buyback_yield": fallback_row['Buyback TTM (%)'] if fallback_row is not None and 'Buyback TTM (%)' in fallback_row else 0.0,
            "total_yield": fallback_row['Omistajille TTM (%)'] if fallback_row is not None and 'Omistajille TTM (%)' in fallback_row else "-",
            "ath_drop": fallback_row['ATH Dippi (%)'] if fallback_row is not None else "-",
            "52w_drop": fallback_row['52v Dippi (%)'] if fallback_row is not None else "-",
            "df_hist": df_hist,
            "df_est": df_est
        }
    except Exception:
        # Täydellinen suojaus: käytetään taulukon valmiita lukuja
        return {
            "symbol": symbol,
            "name": fallback_row['Nimi'] if fallback_row is not None else symbol,
            "sector": "Pörssiyhtiö",
            "industry": fallback_row['Alue'] if fallback_row is not None else "Osakemarkkinat",
            "summary": f"{symbol} on seurantalistan kriteerit täyttävä laatuyhtiö.",
            "price": fallback_row['Hinta'] if fallback_row is not None else "-",
            "currency": "",
            "market_cap": fallback_row['Market Cap (M€/$)'] if fallback_row is not None else "-",
            "pe": "-",
            "fwd_pe": fallback_row['Fwd P/E 27'] if fallback_row is not None else "-",
            "fwd_pe28": fallback_row['Fwd P/E 28'] if fallback_row is not None else "-",
            "peg": "-",
            "roe": float(fallback_row['ROE (%)'])/100 if fallback_row is not None and fallback_row['ROE (%)'] != '-' else None,
            "debt_to_equity": fallback_row['Velka/OmaP (%)'] if fallback_row is not None else "-",
            "dividend_yield": float(fallback_row['Osinko TTM (%)'])/100 if fallback_row is not None and 'Osinko TTM (%)' in fallback_row else None,
            "buyback_yield": fallback_row['Buyback TTM (%)'] if fallback_row is not None and 'Buyback TTM (%)' in fallback_row else 0.0,
            "total_yield": fallback_row['Omistajille TTM (%)'] if fallback_row is not None else "-",
            "ath_drop": fallback_row['ATH Dippi (%)'] if fallback_row is not None else "-",
            "52w_drop": fallback_row['52v Dippi (%)'] if fallback_row is not None else "-",
            "df_hist": pd.DataFrame(),
            "df_est": pd.DataFrame()
        }

def _is_gemini_overload_error(exc):
    """Tunnistaa Gemini API:n ruuhka-, ylikuormitus- ja rate limit -virheet (esim. 503 / 429)."""
    msg = str(exc).lower()
    return any(
        token in msg
        for token in (
            "503",
            "unavailable",
            "overloaded",
            "high demand",
            "429",
            "resource_exhausted",
            "rate limit",
            "too many requests",
            "try again later",
        )
    )


def _build_gemini_prompt(data):
    """Rakentaa tiiviin ja nopeasti generoitavan analyysikehotteen yhtiön luvuista."""
    return f"""Olet kokenut osakeanalyytikko. Laadi suomeksi napakka, selkeä ja ytimekäs sijoitusyhteenveto (yhteensä noin 250–350 sanaa) seuraavasta pörssiyhtiöstä:

YHTIÖN PERUSTIEDOT:
- Nimi: {data['name']} ({data['symbol']})
- Toimiala & Sektori: {data['industry']} | {data['sector']}
- Nykykurssi: {data['price']} (ATH-dippi: {data['ath_drop']}%, 52v-dippi: {data['52w_drop']}%)
- Arvostus: Fwd P/E 2027: {data['fwd_pe']}, Fwd P/E 2028: {data['fwd_pe28']}
- ROE: {round(data['roe']*100, 1) if data['roe'] else '-'}% | Velka/OmaP: {data['debt_to_equity']}% | Omistajapalautus: {data['total_yield']}%

LIIKETOIMINTAKUVAUS:
{data['summary'][:500]}

TALOUSLUVUT (3V):
{data['df_hist'].to_markdown(index=False) if not data['df_hist'].empty else 'Ei historiataulukkoa saatavilla'}

ENNUSTEET (2V):
{data['df_est'].to_markdown(index=False) if not data['df_est'].empty else 'Ei ennustetaulukkoa saatavilla'}

Vastaa tiiviisti tällä rakenteella:
### 1. 🏢 Liiketoimintamalli ja markkina-asema
(2–3 virkettä)
### 2. 📊 Talouskehitys ja ennusteet
(2–3 virkettä toteutuneista luvuista ja ennusteista)
### 3. 💪 Keskeiset vahvuudet
- 3 lyhyttä luetelmakohtaa
### 4. ⚠️ Keskeiset riskit ja heikkoudet
- 3 lyhyttä luetelmakohtaa
### 5. ⚖️ Sijoittajan yhteenveto
(2–3 virkettä: onko nykyinen dippi kiinnostava ja millaiselle sijoittajalle osake sopii)
"""


def _build_gemini_config(thinking_level=DEFAULT_THINKING_LEVEL):
    """Luo GenerateContentConfig-asetuksen kevyemmällä thinking_level-tasolla."""
    level = (thinking_level or DEFAULT_THINKING_LEVEL).strip().lower()
    try:
        from google.genai import types
        return types.GenerateContentConfig(
            thinking_config=types.ThinkingConfig(thinking_level=level),
        )
    except Exception:
        return None


def _format_model_footer(used_model, thinking_level, fallback_from=None):
    """Muotoilee analyysin loppuun tiedon käytetystä mallista ja mahdollisesta ruuhka-varamallista."""
    if fallback_from:
        return (
            f"\n\n---\n*🤖 Analyysi tuotettu varamallilla `{used_model}` (taso: `{thinking_level}`), "
            f"koska `{fallback_from}` oli tilapäisesti ruuhkautunut.*"
        )
    return f"\n\n---\n*🤖 Analyysi tuotettu mallilla: `{used_model}` (taso: `{thinking_level}`)*"


def _build_model_attempt_plan(selected_model):
    """Palauttaa listan (model_id, is_fallback) yritettävässä järjestyksessä."""
    plan = [(selected_model, False)]
    if selected_model != FALLBACK_GEMINI_MODEL:
        plan.append((FALLBACK_GEMINI_MODEL, True))
    return plan


def build_rule_based_analysis(data, has_api_key=False):
    """Välitön sääntöpohjainen pikatiivistelmä (toimii aina ilman API-kutsua)."""
    if not data:
        return "Tietoja ei voitu noutaa."

    roe_val = data['roe'] * 100 if data['roe'] else 0
    try:
        pe_val = float(data['fwd_pe'])
    except Exception:
        pe_val = 999.0
    try:
        debt_val = float(data['debt_to_equity'])
    except Exception:
        debt_val = 0.0

    strengths = []
    weaknesses = []

    if roe_val >= 20:
        strengths.append(f"**Huippuluokan pääoman tuotto (ROE {roe_val:.1f} %):** Yhtiö kuuluu tuottavuudeltaan pörssin parhaaseen kymmenykseen.")
    elif roe_val >= 12:
        strengths.append(f"**Vahva kannattavuus (ROE {roe_val:.1f} %):** Pääoman tuotto ylittää selvästi pääomakustannuksen.")
    else:
        weaknesses.append(f"**Maltillinen pääoman tuotto (ROE {roe_val:.1f} %):** Kannattavuus jää jälkeen parhaista laatuyhtiöistä.")

    if pe_val < 15:
        strengths.append(f"**Matalat tuloskertoimet (Fwd P/E 2027: {pe_val:.1f}):** Arvostus tarjoaa turvamarginaalia pitkän aikavälin sijoittajalle.")
    elif pe_val > 30:
        weaknesses.append(f"**Korkeahko arvostuskerroin (Fwd P/E {pe_val:.1f}):** Odotukset ovat korkealla, mikä voi lisätä kurssiheiluntaa tulospettymysten sattuessa.")

    if debt_val > 0 and debt_val < 75:
        strengths.append(f"**Vahva ja vakaa tase (Velkaantuneisuus {debt_val:.0f} %):** Alhainen velkaisuus antaa taloudellista liikkumavaraa ja suojaa korkojen nousulta.")
    elif debt_val > 150:
        weaknesses.append(f"**Kohonnut velkaantuneisuus (Velka/OmaP {debt_val:.0f} %):** Taseessa on runsaasti velkaa, mikä nostaa rahoitusriskiä suhdannelaskussa.")

    try:
        tot_y = float(data['total_yield'])
        if tot_y >= 5.0:
            strengths.append(f"**Erinomainen kokonaisomistajatuotto ({tot_y:.1f} % TTM):** Yhtiö palkitsee omistajia anteliaasti osingoilla ja omien osakkeiden ostoilla.")
    except Exception:
        pass

    try:
        ath_d = float(data['ath_drop'])
        if ath_d <= -30:
            strengths.append(f"**Merkittävä kurssialennus (ATH Dippi {ath_d:.1f} %):** Osake on pudonnut huipputasoiltaan huomattavasti, tarjoten houkuttelevan ostopaikan.")
            weaknesses.append(f"**Syvä kurssilasku (ATH Dippi {ath_d:.1f} %):** Markkinoilla on ollut huolta kasvun hidastumisesta tai lyhyen aikavälin vastatuulesta.")
    except Exception:
        pass

    if not weaknesses:
        weaknesses.append("**Yleinen markkinariski:** Makrotalouden heilahtelut, korkotaso ja toimialan suhdanteet voivat luoda kurssiheiluntaa lyhyellä aikavälillä.")

    strengths_html = "\n".join([f"- {s}" for s in strengths])
    weaknesses_html = "\n".join([f"- {w}" for w in weaknesses])
    hint = (
        "*💡 Paina yllä olevaa **Luo Gemini AI -analyysi** -nappia saadaksesi syvällisemmän tekoälyanalyysin.*"
        if has_api_key
        else "*💡 Haluatko syvemmän Gemini AI -tekstianalyysin? Syötä ilmainen Gemini API -avain vasemman reunan sivupalkkiin.*"
    )

    return f"""
### 🏢 {data['name']} ({data['symbol']}) – {data['industry']}
{data['summary'][:350]}...

### 💪 Keskeiset vahvuudet:
{strengths_html}

### ⚠️ Keskeiset heikkoudet ja riskit:
{weaknesses_html}

---
{hint}
"""


def stream_gemini_analysis(data, api_key, model_name=DEFAULT_GEMINI_MODEL, thinking_level=DEFAULT_THINKING_LEVEL):
    """Striimaa Gemini-analyysin paloittain. Yrittää kerran uudelleen ja vaihtaa ruuhkassa varamalliin."""
    selected_model = (model_name or DEFAULT_GEMINI_MODEL).strip()
    level = (thinking_level or DEFAULT_THINKING_LEVEL).strip().lower()
    prompt = _build_gemini_prompt(data)
    config = _build_gemini_config(level)

    from google import genai
    client = genai.Client(api_key=api_key.strip())

    last_err = None
    for candidate_model, is_fallback in _build_model_attempt_plan(selected_model):
        max_attempts = 2 if not is_fallback else 1
        for attempt in range(max_attempts):
            try:
                kwargs = {"model": candidate_model, "contents": prompt}
                if config is not None:
                    kwargs["config"] = config
                stream_iter = iter(client.models.generate_content_stream(**kwargs))

                # Haetaan ensimmäinen tekstipala ennen yieldiä, jotta 503/ruuhka saadaan kiinni siististi
                first_chunk = ""
                for chunk in stream_iter:
                    txt = getattr(chunk, "text", None)
                    if txt:
                        first_chunk = txt
                        break

                if not first_chunk:
                    raise RuntimeError("Tyhjä vastaus mallilta")

                yield first_chunk
                for chunk in stream_iter:
                    txt = getattr(chunk, "text", None)
                    if txt:
                        yield txt
                yield _format_model_footer(
                    candidate_model,
                    level,
                    fallback_from=selected_model if is_fallback else None,
                )
                return
            except Exception as err:
                last_err = err
                if _is_gemini_overload_error(err):
                    if attempt + 1 < max_attempts:
                        time.sleep(1.5)
                        continue
                    # Siirrytään varamalliin (jos sellainen on listassa)
                    break
                # Ei-ruuhkavirhe (esim. virheellinen API-avain) -> lopetetaan heti
                raise

    if last_err is not None:
        raise last_err
    raise RuntimeError("Gemini-analyysin tuottaminen epäonnistui")


def generate_gemini_analysis(data, api_key=None, model_name=DEFAULT_GEMINI_MODEL, thinking_level=DEFAULT_THINKING_LEVEL):
    """Luo AI-yhteenvedon Gemini-mallilla (retry + ruuhka-varamalli) tai sääntöpohjaisella moottorilla."""
    if not data:
        return "Tietoja ei voitu noutaa."

    if api_key and api_key.strip():
        selected_model = (model_name or DEFAULT_GEMINI_MODEL).strip()
        level = (thinking_level or DEFAULT_THINKING_LEVEL).strip().lower()
        prompt = _build_gemini_prompt(data)
        config = _build_gemini_config(level)
        last_err = None

        try:
            from google import genai
            client = genai.Client(api_key=api_key.strip())

            for candidate_model, is_fallback in _build_model_attempt_plan(selected_model):
                max_attempts = 2 if not is_fallback else 1
                for attempt in range(max_attempts):
                    try:
                        kwargs = {"model": candidate_model, "contents": prompt}
                        if config is not None:
                            kwargs["config"] = config
                        resp = client.models.generate_content(**kwargs)
                        if resp and resp.text:
                            return resp.text + _format_model_footer(
                                candidate_model,
                                level,
                                fallback_from=selected_model if is_fallback else None,
                            )
                        raise RuntimeError("Tyhjä vastaus mallilta")
                    except Exception as err:
                        last_err = err
                        if _is_gemini_overload_error(err):
                            if attempt + 1 < max_attempts:
                                time.sleep(1.5)
                                continue
                            break
                        raise
        except Exception as err:
            last_err = err

        if last_err is not None:
            st.warning(f"Gemini API -kutsu mallilla `{selected_model}` ei onnistunut ({last_err}). Näytetään sääntöpohjainen analyysi.")

    return build_rule_based_analysis(data, has_api_key=bool(api_key and api_key.strip()))

# -------------------------------------------------------------
# 5. SUODATUS JA STREAMLIT KÄYTTÖLIITTYMÄ
# -------------------------------------------------------------

def apply_filters(df_raw, min_mcap, min_drop_ath, max_pe27, min_roe, search_query=""):
    """Suodattaa skannatun datan sivupalkin säätimillä ilman uutta Yahoo-hakua."""
    df_filtered = df_raw.copy()

    # 0. Minimi Markkina-arvo
    if 'Market Cap (M€/$)' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['Market Cap (M€/$)'] >= min_mcap]

    # 1. ATH Dippi
    if 'ATH Dippi (%)' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['ATH Dippi (%)'] <= min_drop_ath]

    # 2. P/E 27
    def filter_pe(val):
        if val == "-":
            return True
        try:
            return float(val) <= max_pe27
        except Exception:
            return True

    if 'Fwd P/E 27' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['Fwd P/E 27'].apply(filter_pe)]

    # 3. ROE
    def filter_roe(val):
        if val == "-":
            return False
        try:
            return float(val) >= min_roe
        except Exception:
            return False

    if 'ROE (%)' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['ROE (%)'].apply(filter_roe)]

    # 4. Hakusuodatin
    if search_query:
        q = search_query.lower()
        df_filtered = df_filtered[
            df_filtered['Symboli'].astype(str).str.lower().str.contains(q, regex=False, na=False) |
            df_filtered['Nimi'].astype(str).str.lower().str.contains(q, regex=False, na=False) |
            df_filtered['Alue'].astype(str).str.lower().str.contains(q, regex=False, na=False)
        ]

    return df_filtered.reset_index(drop=True)


def main():
    # Määritellään sivun asetukset mobiiliystävällisiksi
    st.set_page_config(
        page_title="Laatuyhtiöt Alennuksessa",
        page_icon="🎯",
        layout="wide",
        initial_sidebar_state="expanded"
    )

    # Tyylittely
    st.markdown("""
    <style>
        .metric-card {
            background-color: #1e293b;
            border-radius: 10px;
            padding: 16px;
            border: 1px solid #334155;
        }
        .stDataFrame {
            border-radius: 10px;
            overflow: hidden;
        }
        .ai-box {
            background-color: #0f172a;
            border: 1px solid #38bdf8;
            border-radius: 12px;
            padding: 20px;
            margin-top: 15px;
            margin-bottom: 25px;
            color: #f8fafc;
            line-height: 1.6;
        }
        .strength-card {
            background-color: rgba(16, 185, 129, 0.12);
            border-left: 4px solid #10b981;
            padding: 14px;
            border-radius: 8px;
            margin-bottom: 12px;
        }
        .weakness-card {
            background-color: rgba(239, 68, 68, 0.12);
            border-left: 4px solid #ef4444;
            padding: 14px;
            border-radius: 8px;
            margin-bottom: 12px;
        }
    </style>
    """, unsafe_allow_html=True)

    st.title("🎯 Laatuyhtiöt Alennuksessa")
    st.caption("Etsi tilapäisesti pudonneet laatuyhtiöt S&P 500:sta ja Pohjoismaista. Klikkaa osaketta nähdäksesi tekoäly-yhteenvedon ja talousluvut.")

    # Sivupalkin asetukset & suodattimet
    with st.sidebar:
        st.header("⚙️ Suodattimet")

        selected_markets = st.multiselect(
            "Valitse markkinat:",
            options=["USA (S&P 500)", "Suomi", "Ruotsi", "Tanska", "Norja"],
            default=["USA (S&P 500)", "Suomi", "Ruotsi", "Tanska", "Norja"]
        )

        min_mcap = st.slider(
            "Minimi Markkina-arvo (M€/$):",
            min_value=50,
            max_value=2000,
            value=150,
            step=50,
            help="Suodattaa kaikkein pienimmät mikroyhtiöt pois (Mid & Large Cap fokus)."
        )

        min_drop_ath = st.slider("Minimi ATH-dippi (%):", min_value=-80, max_value=0, value=-15, step=5)
        max_pe27 = st.slider("Maksimi Fwd P/E 2027:", min_value=5.0, max_value=45.0, value=30.0, step=1.0)
        min_roe = st.slider("Minimi ROE (%):", min_value=0.0, max_value=35.0, value=10.0, step=1.0)

        st.divider()
        st.subheader("🤖 Tekoälyasetukset")
        gemini_key_input = st.text_input(
            "Gemini API -avain (valinnainen):",
            value=st.session_state.get("gemini_api_key", os.environ.get("GEMINI_API_KEY", "")),
            type="password",
            help="Voit hakea ilmaisen API-avaimen osoitteesta aistudio.google.com"
        )
        st.session_state["gemini_api_key"] = gemini_key_input.strip()

        model_options = list(GEMINI_MODELS.keys())
        default_model = st.session_state.get("gemini_model", DEFAULT_GEMINI_MODEL)
        default_model_idx = model_options.index(default_model) if default_model in model_options else 0
        selected_gemini_model = st.selectbox(
            "Gemini-malli:",
            options=model_options,
            index=default_model_idx,
            format_func=lambda m: GEMINI_MODELS[m],
            help="Gemini 4 Hydrogen ja 3.5 Flash-Lite toimivat ilmaisella API-tasolla. Neon ja Carbon vaativat maksullisen API-tason."
        )
        st.session_state["gemini_model"] = selected_gemini_model

        thinking_options = list(THINKING_LEVELS.keys())
        default_thinking = st.session_state.get("gemini_thinking_level", DEFAULT_THINKING_LEVEL)
        default_thinking_idx = thinking_options.index(default_thinking) if default_thinking in thinking_options else 0
        selected_thinking_level = st.selectbox(
            "AI-päättelytaso:",
            options=thinking_options,
            index=default_thinking_idx,
            format_func=lambda lvl: THINKING_LEVELS[lvl],
            help="Low on selvästi nopein ja kevyin (suositus). High miettii pidempään ennen vastaamista."
        )
        st.session_state["gemini_thinking_level"] = selected_thinking_level

        st.divider()
        if st.button("🔄 Pakota päivitys (Tyhjennä välimuisti)", use_container_width=True):
            st.cache_data.clear()
            st.session_state.pop("ai_analyses", None)
            st.rerun()

    if not selected_markets:
        st.info("Valitse vähintään yksi markkina vasemman reunan sivupalkista.")
        st.stop()

    # Ladataan data (markkinakohtaisesti välimuistitettu; liukusäätimet eivät käynnistä uutta hakua)
    with st.spinner("⚡ Haetaan ja analysoidaan pörssidatoja..."):
        df_raw, scan_summary = run_cached_scan(selected_markets)

    if df_raw.empty:
        st.warning("Ei dataa saatavilla tai valituilta markkinoilta ei löytynyt kohteita.")
        st.stop()

    # Suodatetaan käyttäjän säätimien mukaan (ennen hakukenttää mittareita varten)
    df_criteria = apply_filters(df_raw, min_mcap, min_drop_ath, max_pe27, min_roe)

    # Mittaristokortit
    col1, col2, col3, col4 = st.columns(4)
    col1.metric(
        "Skannatut yhtiöt",
        f"{len(df_raw)} kpl",
        delta=f"{scan_summary['total_targets']} kohteesta" if scan_summary["total_targets"] else None,
        delta_color="off",
        help="Onnistuneesti analysoidut yhtiöt valituilta markkinoilta ennen sivupalkin suodattimia."
    )
    col2.metric("Kriteerit täyttävät", f"{len(df_criteria)} kpl")
    if not df_criteria.empty:
        top_stock = df_criteria.iloc[0]['Symboli']
        avg_ath = round(df_criteria['ATH Dippi (%)'].mean(), 1)
        col3.metric("Kärkiyhtiö", top_stock)
        col4.metric("Keskidippi ATH:sta", f"{avg_ath} %")

    # Läpinäkyvä diagnostiikka mahdollisista rajoituksista tai varalistoista
    total_failed = scan_summary["total_rate_limited"] + scan_summary["total_errors"]
    if scan_summary["used_csv_fallback"]:
        st.warning(
            "Live-haku palautti liian vähän tuloksia (esim. Yahoo Financen tilapäinen rajoitus). "
            "Näytetään aiemmin tallennettu varadata (`synteesi_sp500_nordic.csv`)."
        )
    elif total_failed > 0 or scan_summary["used_fallback_list"]:
        notices = []
        if scan_summary["used_fallback_list"]:
            notices.append("Osa markkinoista käytti suppeampaa varalistaa lähdelistan latausvirheen vuoksi.")
        if total_failed > 0:
            notices.append(
                f"{total_failed} yhtiötä epäonnistui uudelleenyrityksistä huolimatta "
                f"(rate limit: {scan_summary['total_rate_limited']}, muut virheet: {scan_summary['total_errors']})."
            )
        if scan_summary["uncached_markets"]:
            notices.append(
                f"Vajaita markkinoita ({', '.join(scan_summary['uncached_markets'])}) ei lukittu 6h välimuistiin."
            )
        st.warning(" ".join(notices))

    if scan_summary["per_market"]:
        with st.expander("📊 Skannauksen tila ja kattavuus markkinoittain", expanded=False):
            status_rows = []
            for s in scan_summary["per_market"]:
                failed_m = s["rate_limited"] + s["errors"]
                if s["used_fallback_list"]:
                    state_lbl = "Varalista (ei välimuistissa)"
                elif not s["cached"]:
                    state_lbl = "Vajaa (ei välimuistissa)"
                else:
                    state_lbl = "OK (välimuistissa 6h)"
                status_rows.append({
                    "Markkina": s["region"],
                    "Kohteita listalla": s["targets"],
                    "Analysoitu": s["analyzed"],
                    "Ei dataa / delistattu": s["no_data"],
                    "Rate limit / virhe": failed_m,
                    "Pelastettu uusintayrityksellä": s["recovered_on_retry"],
                    "Tila": state_lbl,
                })
            st.dataframe(pd.DataFrame(status_rows), use_container_width=True, hide_index=True)

    st.divider()

    # Hakukenttä ja taulukko
    st.subheader("📋 Pörssiseula – Valitse osake nähdäksesi AI-yhteenvedon ja talousluvut")

    search_query = st.text_input("🔍 Etsi osaketta nimellä, symbolilla tai maalla:", placeholder="Esim. Novo, Adobe, Suomi...")
    df_filtered = apply_filters(df_raw, min_mcap, min_drop_ath, max_pe27, min_roe, search_query=search_query)

    # Interaktiivinen taulukko rivivalinnalla
    event = st.dataframe(
        df_filtered,
        use_container_width=True,
        hide_index=True,
        on_select="rerun",
        selection_mode="single-row",
        column_config={
            "Symboli": st.column_config.TextColumn("Symboli", width="small"),
            "Synteesi (0-100)": st.column_config.ProgressColumn("Synteesi 🏆", min_value=0, max_value=100, format="%.1f"),
            "ATH Dippi (%)": st.column_config.NumberColumn("ATH Dippi 🔻", format="%.1f %%"),
            "52v Dippi (%)": st.column_config.NumberColumn("52v Dippi", format="%.1f %%"),
            "Omistajille TTM (%)": st.column_config.NumberColumn("Omistajille 🎁", format="%.2f %%"),
            "Fwd P/E 27": st.column_config.TextColumn("P/E 27 ⚡"),
            "Fwd P/E 28": st.column_config.TextColumn("P/E 28 🔮"),
            "ROE (%)": st.column_config.TextColumn("ROE ⭐"),
        }
    )

    # Tarkistetaan valittu osake (taulukosta klikkaamalla tai valintalaatikosta)
    clicked_ticker = None
    if event and event.selection and event.selection.rows:
        selected_idx = event.selection.rows[0]
        if selected_idx < len(df_filtered):
            clicked_ticker = df_filtered.iloc[selected_idx]['Symboli']

    # Valintapalkki puhelimelle ja tietokoneelle
    ticker_list = ["(Valitse taulukosta tai valitse tästä valikosta)"] + df_filtered['Symboli'].tolist()
    current_idx = ticker_list.index(clicked_ticker) if clicked_ticker in ticker_list else 0

    selected_ticker = st.selectbox(
        "🔎 Valitse osake tarkasteluun & AI-analyysiin:",
        options=ticker_list,
        index=current_idx
    )

    if selected_ticker == "(Valitse taulukosta tai valitse tästä valikosta)":
        selected_ticker = clicked_ticker

    # -------------------------------------------------------------
    # 6. YHTIÖKOHTAINEN AI-SYVÄANALYYSI JA ENNUSTEET
    # -------------------------------------------------------------

    if selected_ticker and selected_ticker != "(Valitse taulukosta tai valitse tästä valikosta)":
        st.divider()

        # Etsitään valitun osakkeen rivitiedot taulukosta
        selected_row = df_filtered[df_filtered['Symboli'] == selected_ticker].iloc[0] if not df_filtered[df_filtered['Symboli'] == selected_ticker].empty else None

        st.markdown(f"## 🤖 AI-Yhteenveto & Talousanalyysi: **{selected_ticker}** ({selected_row['Nimi'] if selected_row is not None else ''})")

        with st.spinner(f"Haetaan yhtiön {selected_ticker} 3v toteutuneet talousluvut ja 2v konsensusennusteet..."):
            deep_data = get_company_deep_dive(selected_ticker, fallback_row=selected_row)

        if not deep_data:
            st.error(f"Yhtiön {selected_ticker} tarkempia tietoja ei voitu noutaa.")
        else:
            # Päämittarit kortteina
            mcol1, mcol2, mcol3, mcol4, mcol5 = st.columns(5)
            mcol1.metric("Nykykurssi", f"{deep_data['price']} {deep_data['currency']}")
            mcol2.metric("Fwd P/E 27", str(deep_data['fwd_pe']))
            mcol3.metric("Fwd P/E 28", str(deep_data['fwd_pe28']))
            mcol4.metric("ROE", f"{round(deep_data['roe']*100, 1)} %" if deep_data['roe'] else "-")
            mcol5.metric("Omistajapalautus", f"{deep_data['total_yield']} %")

            # Välilehdet: 1. AI-Yhteenveto | 2. 3v Taloushistoria | 3. 2v Ennusteet
            tab1, tab2, tab3 = st.tabs(["💡 AI-Analyysi (Vahvuudet & Heikkoudet)", "📊 3v Talousluvut (Toteutuneet)", "🔮 2v Ennusteet (Konsensus)"])

            with tab1:
                active_api_key = st.session_state.get("gemini_api_key") or os.environ.get("GEMINI_API_KEY", "")
                try:
                    active_api_key = active_api_key or st.secrets.get("GEMINI_API_KEY", "")
                except Exception:
                    pass
                has_api_key = bool(active_api_key and active_api_key.strip())

                ai_cache = st.session_state.setdefault("ai_analyses", {})
                cache_key = (selected_ticker, selected_gemini_model, selected_thinking_level)

                if has_api_key:
                    cached_text = ai_cache.get(cache_key)
                    if cached_text:
                        st.markdown(f"<div class='ai-box'>{cached_text}</div>", unsafe_allow_html=True)
                        if st.button("🔄 Luo Gemini AI -analyysi uudelleen", key=f"regen_ai_{selected_ticker}"):
                            ai_cache.pop(cache_key, None)
                            st.rerun()
                    else:
                        btn_col, info_col = st.columns([1, 2])
                        run_ai = btn_col.button(
                            "✨ Luo Gemini AI -analyysi",
                            type="primary",
                            use_container_width=True,
                            key=f"run_ai_{selected_ticker}"
                        )
                        info_col.caption(
                            f"Malli: `{selected_gemini_model}` · Taso: `{selected_thinking_level}` "
                            f"(ruuhkassa automaattinen varamalli `{FALLBACK_GEMINI_MODEL}`)"
                        )

                        if run_ai:
                            try:
                                with st.spinner(f"Yhdistetään malliin `{selected_gemini_model}`..."):
                                    stream_gen = stream_gemini_analysis(
                                        deep_data,
                                        api_key=active_api_key,
                                        model_name=selected_gemini_model,
                                        thinking_level=selected_thinking_level,
                                    )
                                    full_text = st.write_stream(stream_gen)
                                if full_text and isinstance(full_text, str):
                                    ai_cache[cache_key] = full_text
                            except Exception as err:
                                st.warning(
                                    f"Gemini API -kutsu ei onnistunut ({err}). "
                                    "Kokeile hetken päästä uudelleen tai valitse kevyin malli (`gemini-3.5-flash-lite`). "
                                    "Näytetään sääntöpohjainen pikatiivistelmä."
                                )
                                fallback_text = build_rule_based_analysis(deep_data, has_api_key=True)
                                st.markdown(f"<div class='ai-box'>{fallback_text}</div>", unsafe_allow_html=True)
                        else:
                            quick_text = build_rule_based_analysis(deep_data, has_api_key=True)
                            st.markdown(f"<div class='ai-box'>{quick_text}</div>", unsafe_allow_html=True)
                else:
                    quick_text = build_rule_based_analysis(deep_data, has_api_key=False)
                    st.markdown(f"<div class='ai-box'>{quick_text}</div>", unsafe_allow_html=True)

            with tab2:
                st.markdown("#### 📈 Toteutuneet keskeiset talousluvut (viimeiset 3 vuotta)")
                if not deep_data['df_hist'].empty:
                    st.dataframe(deep_data['df_hist'], use_container_width=True, hide_index=True)
                else:
                    st.info(f"Tarkkaa 3v tilinpäätöstaulukkoa ei saatu noudettua juuri nyt, mutta yhtiön ROE on {round(deep_data['roe']*100, 1) if deep_data['roe'] else '-'} % ja velkaisuus {deep_data['debt_to_equity']} %.")

            with tab3:
                st.markdown("#### 🎯 Analyytikoiden konsensusennusteet (seuraavat 2 vuotta)")
                if not deep_data['df_est'].empty:
                    st.dataframe(deep_data['df_est'], use_container_width=True, hide_index=True)
                else:
                    st.info(f"Yhtiön Fwd P/E 2027 ennuste on {deep_data['fwd_pe']} ja Fwd P/E 2028 on {deep_data['fwd_pe28']}.")

    st.divider()

    # Lataus CSV:ksi
    csv = df_filtered.to_csv(index=False).encode('utf-8-sig')
    st.download_button(
        label="📥 Lataa seulan tulokset Excel/CSV-tiedostona",
        data=csv,
        file_name=f"laatuyhtiot_{datetime.now().strftime('%Y%m%d')}.csv",
        mime="text/csv",
        use_container_width=True
    )


if __name__ == "__main__":
    main()

