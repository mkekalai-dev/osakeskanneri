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
import json
import math
import time
import random
from datetime import datetime, timezone
import concurrent.futures
import requests
import pandas as pd
import yfinance as yf
import streamlit as st

# Skannauksen vakaus- ja rinnakkaisuusparametrit
MAX_WORKERS_PRIMARY = 5
MAX_WORKERS_FAST = 8
MAX_WORKERS_RETRY = 2
RETRY_COOLDOWN_SECONDS = 2.5
ATH_BATCH_CHUNK_SIZE = 100
MAX_CACHEABLE_FAILURE_RATIO = 0.10

ALL_MARKETS = ["USA (S&P 500)", "Suomi", "Ruotsi", "Tanska", "Norja"]
SNAPSHOT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
SNAPSHOT_CSV_PATH = os.path.join(SNAPSHOT_DIR, "scan_snapshot.csv")
SNAPSHOT_META_PATH = os.path.join(SNAPSHOT_DIR, "scan_meta.json")

STRING_DISPLAY_COLUMNS = [
    'Sektori', 'Fwd P/E 27', 'Fwd P/E 28', 'EV/EBIT', 'FCF Yield (%)',
    'FCF-katettu', 'Nettovelka/EBITDA', 'ROE (%)', 'Liikevoitto-%', 'Velka/OmaP (%)'
]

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


NORDIC_YAHOO_REGIONS = {
    "Suomi": ("fi", ".HE"),
    "Ruotsi": ("se", ".ST"),
    "Tanska": ("dk", ".CO"),
    "Norja": ("no", ".OL"),
}


def _fetch_nordic_region_from_yahoo(region_code, suffix):
    """Hakee aktiiviset pohjoismaiset osakkeet suoraan Yahoo Financen Equity Screeneristä."""
    from yfinance import EquityQuery

    query = EquityQuery('and', [
        EquityQuery('eq', ['region', region_code]),
        EquityQuery('gt', ['intradaymarketcap', 0]),
    ])

    symbols = []
    offset = 0
    page_size = 250
    while offset < 2500:
        res = yf.screen(
            query,
            size=page_size,
            offset=offset,
            sortField='intradaymarketcap',
            sortAsc=False,
        )
        quotes = res.get('quotes') or []
        if not quotes:
            break
        for q in quotes:
            sym = str(q.get('symbol') or '').strip().upper()
            if sym and sym.endswith(suffix):
                symbols.append(sym)
        offset += len(quotes)
        total = int(res.get('total') or 0)
        if offset >= total or len(quotes) < page_size:
            break

    return list(dict.fromkeys(symbols))


def _fetch_nordic_tickers_from_investpy():
    """Varalähde (siivottu investpy CSV), jos Yahoo Screener ei ole tavoitettavissa."""
    url = 'https://raw.githubusercontent.com/alvarobartt/investpy/master/investpy/resources/stocks.csv'
    r = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'}, timeout=15)
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))

    def clean_share_class(s, suffix):
        s = str(s).strip()
        lower_s = s.lower()
        if lower_s.endswith('pref') and len(s) > 4:
            return f"{s[:-4].upper()}-PREF{suffix}"
        if len(s) > 1 and s[-1] in ('a', 'b', 'c', 'd', 'r'):
            return f"{s[:-1].upper()}-{s[-1].upper()}{suffix}"
        return f"{s.upper()}{suffix}"

    fi = df[df['country'] == 'finland']['symbol'].dropna().apply(lambda s: f"{str(s).strip().upper()}.HE").tolist()
    se = df[df['country'] == 'sweden']['symbol'].dropna().apply(lambda s: clean_share_class(s, '.ST')).tolist()
    dk = df[df['country'] == 'denmark']['symbol'].dropna().apply(lambda s: clean_share_class(s, '.CO')).tolist()
    no = df[df['country'] == 'norway']['symbol'].dropna().apply(
        lambda s: f"{str(s).strip().upper().removesuffix('-ME')}.OL"
    ).tolist()

    return {
        "Suomi": list(dict.fromkeys(fi)),
        "Ruotsi": list(dict.fromkeys(se)),
        "Tanska": list(dict.fromkeys(dk)),
        "Norja": list(dict.fromkeys(no)),
    }


@st.cache_data(ttl=86400, show_spinner=False)
def _fetch_nordic_tickers_live():
    """Hakee Pohjoismaiden aktiiviset pörssilistat suoraan Yahoo Financen omasta screeneristä."""
    nordics = {}
    yahoo_ok = True

    for country_name, (region_code, suffix) in NORDIC_YAHOO_REGIONS.items():
        try:
            syms = _fetch_nordic_region_from_yahoo(region_code, suffix)
            if syms:
                nordics[country_name] = syms
            else:
                yahoo_ok = False
        except Exception:
            yahoo_ok = False

    if not yahoo_ok:
        try:
            csv_fallback = _fetch_nordic_tickers_from_investpy()
            for country_name in NORDIC_YAHOO_REGIONS:
                if not nordics.get(country_name) and csv_fallback.get(country_name):
                    nordics[country_name] = csv_fallback[country_name]
        except Exception:
            pass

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


def batch_fetch_ath_and_active(symbols, chunk_size=ATH_BATCH_CHUNK_SIZE):
    """Hakee 5v ATH-huiput erissä ja tunnistaa samalla kuolleet/delistatut symbolit ilman dataa.

    Palauttaa (ath_map, dead_tickers). Symboli merkitään kuolleeksi vain, jos erän lataus
    onnistui (palautti dataa) mutta kyseisellä symbolilla ei ollut yhtään positiivista kurssia.
    """
    unique_syms = list(dict.fromkeys(symbols))
    if not unique_syms:
        return {}, set()

    ath_map = {}
    dead_tickers = set()

    for start_idx in range(0, len(unique_syms), chunk_size):
        chunk = unique_syms[start_idx:start_idx + chunk_size]
        df = None
        chunk_ok = False
        for attempt in range(2):
            try:
                df = yf.download(
                    chunk,
                    period="5y",
                    interval="1mo",
                    group_by="ticker",
                    auto_adjust=True,
                    threads=8,
                    progress=False,
                    timeout=15,
                )
                if df is not None and not df.empty:
                    chunk_ok = True
                break
            except Exception as exc:
                if attempt == 0 and _is_rate_limit_error(exc):
                    time.sleep(1.5 + random.uniform(0.2, 0.6))
                else:
                    df = None
                    break

        if chunk_ok and df is not None and not df.empty:
            found_in_chunk = set()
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
                                        found_in_chunk.add(sym)
                        except Exception:
                            continue
            elif len(chunk) == 1 and 'High' in df.columns:
                try:
                    highs = pd.to_numeric(df['High'], errors='coerce').dropna()
                    if not highs.empty:
                        val = float(highs.max())
                        if math.isfinite(val) and val > 0:
                            ath_map[chunk[0]] = val
                            found_in_chunk.add(chunk[0])
                except Exception:
                    pass

            # Merkitään kuolleiksi vain jos erästä oikeasti saatiin dataa muille symboleille
            if found_in_chunk:
                for sym in chunk:
                    if sym not in found_in_chunk:
                        dead_tickers.add(sym)

        if start_idx + chunk_size < len(unique_syms):
            time.sleep(0.15)

    return ath_map, dead_tickers


def batch_fetch_ath_highs(symbols, chunk_size=ATH_BATCH_CHUNK_SIZE):
    """Hakee 5 vuoden huippukurssit (ATH) erissä kuukausidatasta ylimääräisten API-kutsujen välttämiseksi."""
    ath_map, _ = batch_fetch_ath_and_active(symbols, chunk_size=chunk_size)
    return ath_map


_DEFAULT_BATCH_ATH_FN = batch_fetch_ath_highs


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


def analyze_ticker(sym, region, ath_map=None, fast_mode=False):
    """Analysoi yksittäisen osakkeen fundamentit.

    fast_mode=True tekee vain 1 Yahoo-kutsun (t.info) 3× nopeampaan live-päivitykseen.
    fast_mode=False hakee lisäksi t.earnings_estimate ja t.cashflow (omien ostot & tarkka P/E 28).
    """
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
        if not fast_mode:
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
            try:
                fpe = float(i.get('forwardPE'))
                if math.isfinite(fpe) and fpe > 0:
                    pe27 = round(fpe, 1)
                    if pe28 is None:
                        eg = i.get('earningsGrowth')
                        if eg is not None and _is_number(eg) and -0.3 < float(eg) < 1.0:
                            pe28 = round(fpe / (1.0 + float(eg)), 1)
            except Exception:
                pass

        # Omistajapalautus TTM (Osingot + Omien osakkeiden ostot) + Vapaa kassavirta (FCF)
        div_y, bb_y, tot_yield = 0.0, 0.0, 0.0
        fcf_raw = i.get('freeCashflow')

        if fast_mode:
            # 1-kutsun tila: käytetään t.info:n trailingAnnualDividendYield (aina desimaaliluku)
            tady = i.get('trailingAnnualDividendYield')
            if tady is not None and _is_number(tady) and float(tady) >= 0:
                div_y = round(float(tady) * 100, 2)
                tot_yield = div_y
        elif market_cap and market_cap > 0:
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

                    if fcf_raw is None:
                        if 'Free Cash Flow' in cf.index:
                            v = cf.loc['Free Cash Flow'].dropna()
                            if not v.empty:
                                fcf_raw = float(v.iloc[0])
                        elif 'Operating Cash Flow' in cf.index and 'Capital Expenditure' in cf.index:
                            ocf_v = cf.loc['Operating Cash Flow'].dropna()
                            capex_v = cf.loc['Capital Expenditure'].dropna()
                            if not ocf_v.empty and not capex_v.empty:
                                fcf_raw = float(ocf_v.iloc[0]) - abs(float(capex_v.iloc[0]))
            except Exception:
                pass

        # FCF Yield (%) ja kassavirtasuoja (kattaako FCF osingot + buybackit)
        fcf_yield = None
        if fcf_raw is not None and market_cap and market_cap > 0:
            try:
                fcf_f = float(fcf_raw)
                if math.isfinite(fcf_f):
                    fcf_yield = round((fcf_f / market_cap) * 100, 2)
            except Exception:
                fcf_yield = None

        if fcf_yield is None:
            fcf_covered = "-"
        elif fcf_yield <= 0:
            fcf_covered = "❌"
        elif fcf_yield >= tot_yield:
            fcf_covered = "✅"
        else:
            fcf_covered = "⚠️"

        # EV/EBIT (taseen velat ja kassa huomioiva arvostuskerroin)
        ev_ebit = None
        ev = i.get('enterpriseValue')
        total_rev = i.get('totalRevenue')
        if ev and ev > 0 and total_rev and total_rev > 0 and op_margin is not None and op_margin > 0:
            try:
                ebit_est = float(total_rev) * float(op_margin)
                if ebit_est > 0:
                    val = float(ev) / ebit_est
                    if math.isfinite(val) and val > 0:
                        ev_ebit = round(val, 1)
            except Exception:
                ev_ebit = None

        # Nettovelka / EBITDA (negatiivinen = nettokassainen yhtiö)
        net_debt_ebitda = None
        total_debt = i.get('totalDebt')
        total_cash = i.get('totalCash')
        ebitda = i.get('ebitda')
        if total_debt is not None and total_cash is not None and ebitda and ebitda > 0:
            try:
                nd_val = (float(total_debt) - float(total_cash)) / float(ebitda)
                if math.isfinite(nd_val):
                    net_debt_ebitda = round(nd_val, 2)
            except Exception:
                net_debt_ebitda = None

        name = i.get('shortName') or i.get('longName') or sym
        currency = i.get('currency', '')
        sector = i.get('sector') or "Ei tiedossa"

        return {
            "Symboli": sym,
            "Nimi": name.strip()[:24],
            "Alue": region,
            "Sektori": sector,
            "Hinta": f"{round(price, 2)} {currency}",
            "Market Cap (M€/$)": round(market_cap / 1_000_000, 0) if market_cap else 0,
            "ATH Dippi (%)": d_ath,
            "52v Dippi (%)": d52,
            "Fwd P/E 27": str(pe27) if pe27 else "-",
            "Fwd P/E 28": str(pe28) if pe28 else "-",
            "EV/EBIT": str(ev_ebit) if ev_ebit is not None else "-",
            "FCF Yield (%)": str(fcf_yield) if fcf_yield is not None else "-",
            "FCF-katettu": fcf_covered,
            "Osinko TTM (%)": div_y,
            "Buyback TTM (%)": bb_y,
            "Omistajille TTM (%)": tot_yield,
            "ROE (%)": str(roe_val) if roe_val is not None else "-",
            "Liikevoitto-%": str(op_margin_val) if op_margin_val is not None else "-",
            "Nettovelka/EBITDA": str(net_debt_ebitda) if net_debt_ebitda is not None else "-",
            "Velka/OmaP (%)": str(round(debt_eq, 1)) if debt_eq is not None else "-",
            "_pe27": pe27,
            "_ev_ebit": ev_ebit,
            "_fcf_yield": fcf_yield,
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


def _execute_market_scan(region, tickers, used_fallback=False, fast_mode=False, progress_cb=None):
    """Suorittaa yhden markkinan skannauksen: rinnakkainen 5v ATH-erähaku + yhtiöanalyysi + jäähdyttelykierros."""
    unique_tickers = list(dict.fromkeys(tickers))

    if progress_cb:
        progress_cb(0, max(len(unique_tickers), 1), f"{region}: haetaan 5v huippukurssit ({len(unique_tickers)} kohdetta)...")

    if batch_fetch_ath_highs is _DEFAULT_BATCH_ATH_FN:
        ath_map, _ = batch_fetch_ath_and_active(unique_tickers)
    else:
        ath_map = batch_fetch_ath_highs(unique_tickers)

    # Emme pudota yhtiöitä pois pelkän 5v kuukausihistorian puuttumisen/aikakatkaisun perusteella
    # (esim. ATEA.OL, BAKKA.OL), koska Yahoo Screener & S&P 500 -listat ovat jo aktiivisia.
    dead_tickers = set()
    results_by_sym = {}
    no_data_syms = set()
    active_tickers = unique_tickers
    retry_syms = []

    total_active = len(active_tickers)
    completed_active = 0
    if progress_cb:
        progress_cb(
            0,
            max(total_active, 1),
            f"{region}: analysoidaan {total_active} yhtiötä...",
        )

    # Kierros 1: nopea rinnakkaishaku (8 säiettä fast-tilassa, 5 säiettä täydessä tilassa)
    primary_workers = MAX_WORKERS_FAST if fast_mode else MAX_WORKERS_PRIMARY
    with concurrent.futures.ThreadPoolExecutor(max_workers=primary_workers) as executor:
        future_map = {
            executor.submit(analyze_ticker, s, region, ath_map, fast_mode): s
            for s in active_tickers
        }
        for future in concurrent.futures.as_completed(future_map):
            sym = future_map[future]
            completed_active += 1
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

            if progress_cb and (completed_active % 15 == 0 or completed_active == total_active):
                progress_cb(
                    completed_active,
                    max(total_active, 1),
                    f"{region}: {completed_active}/{total_active} tarkistettu ({len(results_by_sym)} analysoitu)...",
                )

    # Kierros 2: jäähdyttely + uudelleenyritys vain ohimeneville virheille / rate limiteille
    still_rate_limited = set()
    still_error = set()
    recovered_count = 0

    if retry_syms:
        if progress_cb:
            progress_cb(
                len(unique_tickers),
                max(len(unique_tickers), 1),
                f"{region}: yritetään uudelleen {len(retry_syms)} rajoitettua yhtiötä...",
            )
        time.sleep(RETRY_COOLDOWN_SECONDS)
        with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS_RETRY) as executor:
            future_map = {
                executor.submit(analyze_ticker, s, region, ath_map, fast_mode): s
                for s in retry_syms
            }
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
        "skipped_dead": len(dead_tickers),
        "rate_limited": len(still_rate_limited),
        "errors": len(still_error),
        "retried": len(retry_syms),
        "recovered_on_retry": recovered_count,
        "used_fallback_list": used_fallback,
        "fast_mode": fast_mode,
        "cached": True,
    }
    return records, stats


@st.cache_data(ttl=21600, show_spinner=False)
def _scan_single_market_cached(region, fast_mode=False, _progress_cb=None):
    """Välimuistittaa yksittäisen markkinan tulokset 6 tunniksi, jos skannaus onnistui luotettavasti."""
    tickers, used_fallback = _get_market_tickers(region)
    records, stats = _execute_market_scan(
        region,
        tickers,
        used_fallback=used_fallback,
        fast_mode=fast_mode,
        progress_cb=_progress_cb,
    )

    failed_count = stats["rate_limited"] + stats["errors"]
    failure_ratio = failed_count / stats["targets"] if stats["targets"] > 0 else 0.0

    # Ei lukita välimuistiin varalistalla tehtyä, tyhjää tai pahasti rajoitettua ajoa
    if used_fallback or (stats["targets"] > 0 and stats["analyzed"] == 0) or failure_ratio >= MAX_CACHEABLE_FAILURE_RATIO:
        stats["cached"] = False
        raise _UncacheableScanResult(records, stats)

    return records, stats


def scan_single_market(region, fast_mode=False, progress_cb=None):
    """Hakee yksittäisen markkinan yhtiöt. Vajaita ajoja ei tallenneta välimuistiin."""
    try:
        return _scan_single_market_cached(region, fast_mode=fast_mode, _progress_cb=progress_cb)
    except _UncacheableScanResult as uncached:
        return uncached.records, uncached.stats


def build_scored_dataframe(records):
    """Laskee 4-pilarin synteesipisteet (25% Arvostus P/E & EV/EBIT + 25% ROE + 25% FCF Yield + 25% FCF-katettu palautus)."""
    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)

    def inverse_multiple_score(v, max_valid=80.0):
        try:
            val = float(v)
            return 1.0 / val if 0 < val < max_valid else 0.0
        except Exception:
            return 0.0

    # 1. Arvostuspilari: Fwd P/E 27 + EV/EBIT (jos molemmat saatavilla, keskiarvo; muuten saatavilla oleva)
    pe_series = df['_pe27'] if '_pe27' in df.columns else pd.Series([None] * len(df))
    pe_rank = pe_series.apply(lambda v: inverse_multiple_score(v, 80.0)).rank(pct=True) * 100

    if '_ev_ebit' in df.columns and df['_ev_ebit'].notna().any():
        ev_series = df['_ev_ebit']
        ev_rank = ev_series.apply(lambda v: inverse_multiple_score(v, 80.0)).rank(pct=True) * 100
        has_ev = ev_series.apply(lambda v: pd.notna(v) and v != '-' and float(v) > 0 if _is_number(v) else False)
        df['_val_s'] = pe_rank.where(~has_ev, 0.5 * pe_rank + 0.5 * ev_rank)
    else:
        df['_val_s'] = pe_rank

    # 2. Laatupilari: ROE
    roe_series = df['_roe'] if '_roe' in df.columns else pd.Series([None] * len(df))
    df['_roe_s'] = roe_series.apply(lambda v: max(float(v), 0.0) if _is_number(v) else 0.0).rank(pct=True) * 100

    # 3. Kassavirtapilari: FCF Yield (rahoitussektorin puuttuvat FCF-arvot saavat neutraalin 50p tason; negatiivinen FCF = 0)
    if '_fcf_yield' in df.columns and df['_fcf_yield'].notna().any():
        fcf_raw_vals = df['_fcf_yield'].apply(lambda v: max(float(v), 0.0) if _is_number(v) else float('nan'))
        fcf_ranked = fcf_raw_vals.rank(pct=True) * 100
        df['_fcf_s'] = fcf_ranked.fillna(50.0)
    else:
        df['_fcf_s'] = 50.0

    # 4. Omistajapalautuspilari: Osinko + Buyback TTM, rajattuna todelliseen FCF:ään (rankaisee velkaraha-osingoista)
    def effective_yield(row):
        y = float(row['_yield']) if _is_number(row.get('_yield')) else 0.0
        y = max(y, 0.0)
        fcf_y = row.get('_fcf_yield')
        if _is_number(fcf_y):
            return min(y, max(float(fcf_y), 0.0))
        return y

    df['_yd_s'] = df.apply(effective_yield, axis=1).rank(pct=True) * 100

    df['Synteesi (0-100)'] = (
        0.25 * df['_val_s'] + 0.25 * df['_roe_s'] + 0.25 * df['_fcf_s'] + 0.25 * df['_yd_s']
    ).round(1)

    drop_cols = [
        c for c in ['_pe27', '_ev_ebit', '_fcf_yield', '_roe', '_yield', '_mcap', '_val_s', '_roe_s', '_fcf_s', '_yd_s']
        if c in df.columns
    ]
    df = df.drop(columns=drop_cols).sort_values(by=["Synteesi (0-100)", "Symboli"], ascending=[False, True]).reset_index(drop=True)

    # Varmistetaan että kaikki tekstisarakkeet ovat puhtaita stringejä PyArrow-virheiden estämiseksi
    for col in STRING_DISPLAY_COLUMNS:
        if col in df.columns:
            df[col] = df[col].astype(str)

    return df


def _is_number(v):
    """Tarkistaa onko arvo kelvollinen äärellinen luku."""
    if v is None or v == '-':
        return False
    try:
        return math.isfinite(float(v))
    except Exception:
        return False


def has_snapshot(csv_path=SNAPSHOT_CSV_PATH):
    """Tarkistaa onko esiskannattu pikadata-tiedosto saatavilla."""
    return os.path.exists(csv_path) and os.path.getsize(csv_path) > 0


@st.cache_data(ttl=300, show_spinner=False)
def _load_snapshot_files(csv_path, meta_path, csv_mtime, meta_mtime):
    """Lukee esiskannatun CSV- ja metadata-tiedoston välimuistiin."""
    df = pd.read_csv(csv_path)
    for col in STRING_DISPLAY_COLUMNS:
        if col in df.columns:
            df[col] = df[col].fillna("-").astype(str)
    meta = {}
    if meta_path and os.path.exists(meta_path):
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                meta = json.load(f)
        except Exception:
            meta = {}
    return df, meta


def load_snapshot(selected_regions, csv_path=SNAPSHOT_CSV_PATH, meta_path=SNAPSHOT_META_PATH):
    """Lataa valmiin päivittäisen esiskannauksen (<1 s) valituille markkinoille."""
    if not has_snapshot(csv_path):
        return None

    try:
        csv_mtime = os.path.getmtime(csv_path)
        meta_mtime = os.path.getmtime(meta_path) if (meta_path and os.path.exists(meta_path)) else 0.0
        df_all, meta = _load_snapshot_files(csv_path, meta_path, csv_mtime, meta_mtime)
    except Exception:
        return None

    normalized_regions = tuple(sorted(dict.fromkeys(selected_regions)))
    if 'Alue' in df_all.columns and normalized_regions:
        df = df_all[df_all['Alue'].isin(normalized_regions)].reset_index(drop=True)
    else:
        df = df_all.copy().reset_index(drop=True)

    meta_markets = [
        m for m in (meta.get("per_market") or [])
        if m.get("region") in normalized_regions
    ]

    summary = {
        "source": "snapshot",
        "mode": meta.get("mode", "full"),
        "updated_at_utc": meta.get("updated_at_utc"),
        "total_targets": sum(s.get("targets", 0) for s in meta_markets) if meta_markets else len(df),
        "total_analyzed": len(df),
        "total_no_data": sum(s.get("no_data", 0) for s in meta_markets),
        "total_rate_limited": sum(s.get("rate_limited", 0) for s in meta_markets),
        "total_errors": sum(s.get("errors", 0) for s in meta_markets),
        "total_recovered": sum(s.get("recovered_on_retry", 0) for s in meta_markets),
        "used_fallback_list": any(s.get("used_fallback_list", False) for s in meta_markets),
        "uncached_markets": [],
        "used_csv_fallback": False,
        "per_market": meta_markets,
    }
    return df, summary


def run_cached_scan(selected_regions, fast_mode=False, progress_bar=None, status_box=None):
    """Yhdistää valittujen markkinoiden välimuistitetut tulokset ilman että liukusäätimet käynnistävät uutta skannausta."""
    normalized_regions = tuple(sorted(dict.fromkeys(selected_regions)))
    all_records = []
    seen_symbols = set()
    per_market_stats = []
    num_regions = max(len(normalized_regions), 1)

    for idx, region in enumerate(normalized_regions):
        def _cb(done, total, msg, _idx=idx):
            if progress_bar is not None:
                frac = (_idx + min(done / max(total, 1), 1.0)) / num_regions
                progress_bar.progress(min(max(frac, 0.0), 1.0))
            if status_box is not None:
                status_box.caption(f"⚡ {msg}")

        records, stats = scan_single_market(
            region,
            fast_mode=fast_mode,
            progress_cb=_cb if (progress_bar is not None or status_box is not None) else None,
        )
        per_market_stats.append(stats)
        for rec in records:
            sym = rec.get("Symboli")
            if sym not in seen_symbols:
                seen_symbols.add(sym)
                all_records.append(rec)

        if progress_bar is not None:
            progress_bar.progress(min((idx + 1) / num_regions, 1.0))

    summary = {
        "source": "live",
        "mode": "fast" if fast_mode else "full",
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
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

def _parse_yahoo_news(raw_news, limit=6):
    """Jäsentää yfinance t.news -uutiset yhtenäiseen muotoon (tukee uutta ja vanhaa rakennetta)."""
    if not raw_news:
        return []

    parsed = []
    for item in raw_news:
        if not isinstance(item, dict):
            continue
        content = item.get('content') if isinstance(item.get('content'), dict) else item
        title = (content.get('title') or '').strip()
        if not title:
            continue

        # Julkaisupäivä
        date_str = ""
        pub_date = content.get('pubDate') or content.get('displayTime')
        if isinstance(pub_date, str) and len(pub_date) >= 10:
            date_str = pub_date[:10]
        elif isinstance(item.get('providerPublishTime'), (int, float)):
            try:
                date_str = datetime.fromtimestamp(item['providerPublishTime']).strftime('%Y-%m-%d')
            except Exception:
                date_str = ""

        # Julkaisija
        provider = content.get('provider')
        if isinstance(provider, dict):
            publisher = (provider.get('displayName') or '').strip()
        else:
            publisher = str(content.get('publisher') or '').strip()

        # URL
        url = ""
        for url_key in ('canonicalUrl', 'clickThroughUrl'):
            u_obj = content.get(url_key)
            if isinstance(u_obj, dict) and u_obj.get('url'):
                url = str(u_obj['url']).strip()
                break
        if not url and content.get('link'):
            url = str(content['link']).strip()

        summary = (content.get('summary') or content.get('description') or '').strip()
        if len(summary) > 220:
            summary = summary[:217].rstrip() + "..."

        parsed.append({
            "date": date_str or "-",
            "title": title,
            "publisher": publisher or "Yahoo Finance",
            "summary": summary,
            "url": url,
        })
        if len(parsed) >= limit:
            break

    return parsed


def _parse_eps_revisions_and_trend(eps_trend_df, eps_rev_df):
    """Jäsentää 30–90 pv EPS-ennustetrendin ja analyytikkorevisiot (0y ja +1y)."""
    rows = []
    signals = []
    periods = [('0y', 'Kuluva vuosi (0y)'), ('+1y', 'Seuraava vuosi (+1y)')]

    for p, label in periods:
        cur = d30 = d90 = None
        chg_30 = chg_90 = None
        up_30 = down_30 = up_7 = down_7 = None

        if eps_trend_df is not None and not eps_trend_df.empty and p in eps_trend_df.index:
            cur = eps_trend_df.loc[p, 'current'] if 'current' in eps_trend_df.columns else None
            d30 = eps_trend_df.loc[p, '30daysAgo'] if '30daysAgo' in eps_trend_df.columns else None
            d90 = eps_trend_df.loc[p, '90daysAgo'] if '90daysAgo' in eps_trend_df.columns else None
            if _is_number(cur) and _is_number(d30) and abs(float(d30)) > 1e-6:
                chg_30 = round(((float(cur) - float(d30)) / abs(float(d30))) * 100, 1)
            if _is_number(cur) and _is_number(d90) and abs(float(d90)) > 1e-6:
                chg_90 = round(((float(cur) - float(d90)) / abs(float(d90))) * 100, 1)

        if eps_rev_df is not None and not eps_rev_df.empty and p in eps_rev_df.index:
            for col_name, target in (
                ('upLast7days', 'up_7'),
                ('upLast30days', 'up_30'),
                ('downLast7days', 'down_7'),
                ('downLast30days', 'down_30'),
            ):
                if col_name in eps_rev_df.columns and _is_number(eps_rev_df.loc[p, col_name]):
                    val = int(float(eps_rev_df.loc[p, col_name]))
                    if target == 'up_7':
                        up_7 = val
                    elif target == 'up_30':
                        up_30 = val
                    elif target == 'down_7':
                        down_7 = val
                    elif target == 'down_30':
                        down_30 = val

        if cur is None and up_30 is None and down_30 is None:
            continue

        # Määritetään selkeä trendisignaali
        score = 0
        if chg_90 is not None:
            if chg_90 >= 2.0:
                score += 1
            elif chg_90 <= -2.0:
                score -= 1
        if chg_30 is not None:
            if chg_30 >= 1.0:
                score += 1
            elif chg_30 <= -1.0:
                score -= 1
        if up_30 is not None or down_30 is not None:
            net_rev = (up_30 or 0) - (down_30 or 0)
            if net_rev > 0:
                score += 1
            elif net_rev < 0:
                score -= 1

        if score > 0:
            trend_lbl = "🟢 Nousussa"
            signals.append(1)
        elif score < 0:
            trend_lbl = "🔴 Laskussa"
            signals.append(-1)
        else:
            trend_lbl = "⚪ Neutraali"
            signals.append(0)

        rows.append({
            "Jakso": label,
            "EPS nyt": f"{float(cur):.2f}" if _is_number(cur) else "-",
            "30 pv muutos": f"{chg_30:+.1f} %" if chg_30 is not None else "-",
            "90 pv muutos": f"{chg_90:+.1f} %" if chg_90 is not None else "-",
            "Nostot / Laskut (30 pv)": f"{up_30 if up_30 is not None else '-'} / {down_30 if down_30 is not None else '-'}",
            "Nostot / Laskut (7 pv)": f"{up_7 if up_7 is not None else '-'} / {down_7 if down_7 is not None else '-'}",
            "Suunta": trend_lbl,
        })

    df_rev = pd.DataFrame(rows)
    if not signals:
        summary_signal = "Ei ennusterevisiodataa"
    elif sum(signals) > 0:
        summary_signal = "🟢 Ennusteet nousutrendissä"
    elif sum(signals) < 0:
        summary_signal = "🔴 Ennusteet laskutrendissä"
    else:
        summary_signal = "⚪ Ennusteet neutraalit"

    return df_rev, summary_signal


@st.cache_data(ttl=7200, show_spinner=False)
def get_company_deep_dive(symbol, fallback_row=None):
    """Hakee 3 vuoden historiatiedot, 2 vuoden ennusteet, EPS-revisiot, tuoreet uutiset ja profiilin."""
    def _fb(col, default="-"):
        if fallback_row is not None and col in fallback_row:
            return fallback_row[col]
        return default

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

        # Tulosennusteiden trendi & revisiot (30–90 pv)
        try:
            eps_trend = t.eps_trend
        except Exception:
            eps_trend = None
        try:
            eps_revisions = t.eps_revisions
        except Exception:
            eps_revisions = None
        df_revisions, revision_signal = _parse_eps_revisions_and_trend(eps_trend, eps_revisions)

        # Tuoreet uutiset (miksi osake on liikkunut)
        try:
            news_items = _parse_yahoo_news(t.news, limit=6)
        except Exception:
            news_items = []

        # Luodaan fallback-arvot jos info-kutsu on vajaa
        name = info.get('longName') or info.get('shortName') or _fb('Nimi', symbol)
        price = info.get('currentPrice') or info.get('regularMarketPrice') or _fb('Hinta', "-")
        currency = info.get('currency', '')

        return {
            "symbol": symbol,
            "name": name,
            "sector": info.get('sector') or _fb('Sektori', 'Toimiala ei saatavilla'),
            "industry": info.get('industry', 'Sektori ei saatavilla'),
            "summary": info.get('longBusinessSummary') or 'Yhtiö on pörssinoteerattu laatuyhtiö.',
            "price": price,
            "currency": currency,
            "market_cap": info.get('marketCap') or _fb('Market Cap (M€/$)', "-"),
            "pe": info.get('trailingPE') or "-",
            "fwd_pe": info.get('forwardPE') or _fb('Fwd P/E 27', "-"),
            "fwd_pe28": _fb('Fwd P/E 28', "-"),
            "ev_ebit": _fb('EV/EBIT', "-"),
            "fcf_yield": _fb('FCF Yield (%)', "-"),
            "fcf_covered": _fb('FCF-katettu', "-"),
            "net_debt_ebitda": _fb('Nettovelka/EBITDA', "-"),
            "peg": info.get('pegRatio') or "-",
            "roe": info.get('returnOnEquity') or (float(fallback_row['ROE (%)'])/100 if fallback_row is not None and _is_number(fallback_row.get('ROE (%)')) else None),
            "debt_to_equity": info.get('debtToEquity') or _fb('Velka/OmaP (%)', "-"),
            "dividend_yield": info.get('dividendYield') or (float(fallback_row['Osinko TTM (%)'])/100 if fallback_row is not None and _is_number(fallback_row.get('Osinko TTM (%)')) else None),
            "buyback_yield": _fb('Buyback TTM (%)', 0.0),
            "total_yield": _fb('Omistajille TTM (%)', "-"),
            "ath_drop": _fb('ATH Dippi (%)', "-"),
            "52w_drop": _fb('52v Dippi (%)', "-"),
            "df_hist": df_hist,
            "df_est": df_est,
            "df_revisions": df_revisions,
            "revision_signal": revision_signal,
            "news": news_items,
        }
    except Exception:
        # Täydellinen suojaus: käytetään taulukon valmiita lukuja
        return {
            "symbol": symbol,
            "name": _fb('Nimi', symbol),
            "sector": _fb('Sektori', "Pörssiyhtiö"),
            "industry": _fb('Alue', "Osakemarkkinat"),
            "summary": f"{symbol} on seurantalistan kriteerit täyttävä laatuyhtiö.",
            "price": _fb('Hinta', "-"),
            "currency": "",
            "market_cap": _fb('Market Cap (M€/$)', "-"),
            "pe": "-",
            "fwd_pe": _fb('Fwd P/E 27', "-"),
            "fwd_pe28": _fb('Fwd P/E 28', "-"),
            "ev_ebit": _fb('EV/EBIT', "-"),
            "fcf_yield": _fb('FCF Yield (%)', "-"),
            "fcf_covered": _fb('FCF-katettu', "-"),
            "net_debt_ebitda": _fb('Nettovelka/EBITDA', "-"),
            "peg": "-",
            "roe": float(fallback_row['ROE (%)'])/100 if fallback_row is not None and _is_number(fallback_row.get('ROE (%)')) else None,
            "debt_to_equity": _fb('Velka/OmaP (%)', "-"),
            "dividend_yield": float(fallback_row['Osinko TTM (%)'])/100 if fallback_row is not None and _is_number(fallback_row.get('Osinko TTM (%)')) else None,
            "buyback_yield": _fb('Buyback TTM (%)', 0.0),
            "total_yield": _fb('Omistajille TTM (%)', "-"),
            "ath_drop": _fb('ATH Dippi (%)', "-"),
            "52w_drop": _fb('52v Dippi (%)', "-"),
            "df_hist": pd.DataFrame(),
            "df_est": pd.DataFrame(),
            "df_revisions": pd.DataFrame(),
            "revision_signal": "Ei ennusterevisiodataa",
            "news": [],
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
    """Rakentaa tiiviin analyysikehotteen sisältäen kassavirtaluvut, ennusterevisiot ja tuoreet uutiset."""
    df_rev = data.get('df_revisions')
    rev_block = (
        df_rev.to_markdown(index=False)
        if df_rev is not None and not df_rev.empty
        else 'Ei ennusterevisiodataa saatavilla'
    )

    news_items = data.get('news') or []
    if news_items:
        news_lines = []
        for n in news_items[:6]:
            line = f"- [{n.get('date', '-')}] {n.get('title', '')} ({n.get('publisher', '')})"
            if n.get('summary'):
                line += f": {n['summary'][:140]}"
            news_lines.append(line)
        news_block = "\n".join(news_lines)
    else:
        news_block = "Ei tuoreita uutisotsikoita saatavilla"

    return f"""Olet kokenut osakeanalyytikko. Laadi suomeksi napakka, selkeä ja kriittinen sijoitusyhteenveto (noin 250–380 sanaa) seuraavasta pörssiyhtiöstä:

YHTIÖN PERUSTIEDOT & ARVOANSA-MITTARIT:
- Nimi: {data['name']} ({data['symbol']}) | Sektori: {data['sector']} ({data['industry']})
- Nykykurssi: {data['price']} (ATH-dippi: {data['ath_drop']}%, 52v-dippi: {data['52w_drop']}%)
- Arvostus: Fwd P/E 2027: {data['fwd_pe']}, Fwd P/E 2028: {data['fwd_pe28']}, EV/EBIT: {data.get('ev_ebit', '-')}
- Kassavirta & Tase: FCF Yield: {data.get('fcf_yield', '-')}% (FCF-katettu: {data.get('fcf_covered', '-')}), Nettovelka/EBITDA: {data.get('net_debt_ebitda', '-')}x, Velka/OmaP: {data['debt_to_equity']}%
- Kannattavuus & Palautus: ROE: {round(data['roe']*100, 1) if data['roe'] else '-'}% | Omistajapalautus TTM: {data['total_yield']}%
- Ennusterevisiosignaali: {data.get('revision_signal', '-')}

LIIKETOIMINTAKUVAUS:
{data['summary'][:500]}

TALOUSLUVUT (3V):
{data['df_hist'].to_markdown(index=False) if not data['df_hist'].empty else 'Ei historiataulukkoa saatavilla'}

ENNUSTEET (2V):
{data['df_est'].to_markdown(index=False) if not data['df_est'].empty else 'Ei ennustetaulukkoa saatavilla'}

TULOSENNUSTEIDEN TRENDI & REVISIOT (30–90 PV):
{rev_block}

TUOREIMMAT UUTISET (Miksi osake on liikkunut?):
{news_block}

Vastaa tiiviisti tällä rakenteella:
### 1. 🏢 Liiketoimintamalli ja markkina-asema
(2–3 virkettä)
### 2. 📊 Talouskehitys, kassavirta ja ennusterevisiot
(2–3 virkettä: tukevatko kassavirta ja analyytikkorevisiot käännettä vai hiipuuko tulos?)
### 3. 📰 Miksi osake on dipannut? (Tilapäinen häiriö vs. arvoansa)
(2–3 virkettä tuoreiden uutisten ja tase-/kassavirtalukujen valossa)
### 4. 💪 Vahvuudet & ⚠️ Keskeiset riskit
- 3 lyhyttä vahvuutta ja 3 lyhyttä riskiä
### 5. ⚖️ Sijoittajan yhteenveto
(2–3 virkettä: onko nykyinen dippi houkutteleva ostopaikka vai arvoansa?)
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

    if _is_number(data.get('ev_ebit')):
        ev_e = float(data['ev_ebit'])
        if ev_e <= 12:
            strengths.append(f"**Houkutteleva EV/EBIT ({ev_e:.1f}):** Yritysarvo on edullinen suhteessa liikevoittoon myös velat huomioiden.")
        elif ev_e >= 25:
            weaknesses.append(f"**Korkea EV/EBIT ({ev_e:.1f}):** Taseoikaistu arvostus on vaativa.")

    if _is_number(data.get('fcf_yield')):
        fcf_y = float(data['fcf_yield'])
        if fcf_y >= 6.0:
            strengths.append(f"**Vahva vapaa kassavirta (FCF Yield {fcf_y:.1f} %):** Yhtiö tuottaa runsaasti aitoa kassavirtaa markkina-arvoonsa nähden.")
        elif fcf_y <= 0:
            weaknesses.append(f"**Negatiivinen vapaa kassavirta (FCF Yield {fcf_y:.1f} %):** Kassavirta ei tue arvostusta tai voitonjakoa (arvoansariski).")

    if data.get('fcf_covered') == "⚠️":
        weaknesses.append("**Omistajapalautus ylittää vapaan kassavirran:** Osingot ja omien ostot eivät ole täysin vapaan kassavirran kattamia.")

    if _is_number(data.get('net_debt_ebitda')):
        nd = float(data['net_debt_ebitda'])
        if nd <= 0:
            strengths.append(f"**Nettokassainen tase (Nettovelka/EBITDA {nd:.2f}x):** Kassaa on enemmän kuin velkaa.")
        elif nd >= 3.5:
            weaknesses.append(f"**Korkea nettovelkaisuus (Nettovelka/EBITDA {nd:.2f}x):** Velkataakka kasvattaa rahoitusriskiä.")
    elif debt_val > 0 and debt_val < 75:
        strengths.append(f"**Vahva ja vakaa tase (Velkaantuneisuus {debt_val:.0f} %):** Alhainen velkaisuus antaa taloudellista liikkumavaraa ja suojaa korkojen nousulta.")
    elif debt_val > 150:
        weaknesses.append(f"**Kohonnut velkaantuneisuus (Velka/OmaP {debt_val:.0f} %):** Taseessa on runsaasti velkaa, mikä nostaa rahoitusriskiä suhdannelaskussa.")

    rev_sig = data.get('revision_signal', '')
    if "nousutrendissä" in rev_sig.lower():
        strengths.append(f"**Positiiviset tulosrevisiot ({rev_sig}):** Analyytikot ovat nostaneet tulosennusteita viimeisen 30–90 päivän aikana.")
    elif "laskutrendissä" in rev_sig.lower():
        weaknesses.append(f"**Laskevat tulosennusteet ({rev_sig}):** Analyytikot ovat leikanneet ennusteita — tarkista uutisista johtuuko dippi pysyvästä vastatuulesta.")

    try:
        tot_y = float(data['total_yield'])
        if tot_y >= 5.0 and data.get('fcf_covered') != "❌":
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
        "*💡 Paina yllä olevaa **Luo Gemini AI -analyysi** -nappia saadaksesi syvällisemmän tekoälyanalyysin (sisältää tuoreet uutiset & ennusterevisiot).*"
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

def apply_filters(
    df_raw,
    min_mcap,
    min_drop_ath,
    max_pe27,
    min_roe,
    search_query="",
    selected_sectors=None,
    max_ev_ebit=None,
    min_fcf_yield=None,
    max_net_debt_ebitda=None,
    require_fcf_covered=False,
):
    """Suodattaa skannatun datan sivupalkin säätimillä ilman uutta Yahoo-hakua."""
    df_filtered = df_raw.copy()

    # 0. Sektorisuodatin
    if selected_sectors and 'Sektori' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['Sektori'].isin(selected_sectors)]

    # 1. Minimi Markkina-arvo
    if 'Market Cap (M€/$)' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['Market Cap (M€/$)'] >= min_mcap]

    # 2. ATH Dippi
    if 'ATH Dippi (%)' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['ATH Dippi (%)'] <= min_drop_ath]

    # 3. P/E 27
    def filter_pe(val):
        if val == "-":
            return True
        try:
            return float(val) <= max_pe27
        except Exception:
            return True

    if 'Fwd P/E 27' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['Fwd P/E 27'].apply(filter_pe)]

    # 4. ROE
    def filter_roe(val):
        if val == "-":
            return False
        try:
            return float(val) >= min_roe
        except Exception:
            return False

    if 'ROE (%)' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['ROE (%)'].apply(filter_roe)]

    # 5. EV/EBIT (arvoansa- ja taseoikaistu arvostussuodatin; "-" sallitaan esim. pankeille)
    if max_ev_ebit is not None and max_ev_ebit < 50.0 and 'EV/EBIT' in df_filtered.columns:
        def filter_ev_ebit(val):
            if not _is_number(val):
                return True
            return float(val) <= max_ev_ebit
        df_filtered = df_filtered[df_filtered['EV/EBIT'].apply(filter_ev_ebit)]

    # 6. FCF Yield (%) ("-" sallitaan esim. rahoitussektorille, negatiiviset karsitaan kun min_fcf_yield >= 0)
    if min_fcf_yield is not None and min_fcf_yield > -10.0 and 'FCF Yield (%)' in df_filtered.columns:
        def filter_fcf(val):
            if not _is_number(val):
                return True
            return float(val) >= min_fcf_yield
        df_filtered = df_filtered[df_filtered['FCF Yield (%)'].apply(filter_fcf)]

    # 7. Nettovelka / EBITDA ("-" sallitaan rahoitussektorille, nettokassaiset < 0 pääsevät läpi)
    if max_net_debt_ebitda is not None and max_net_debt_ebitda < 10.0 and 'Nettovelka/EBITDA' in df_filtered.columns:
        def filter_net_debt(val):
            if not _is_number(val):
                return True
            return float(val) <= max_net_debt_ebitda
        df_filtered = df_filtered[df_filtered['Nettovelka/EBITDA'].apply(filter_net_debt)]

    # 8. Kassavirtasuoja (tiukka: FCF > 0 ja kattaa osingot + buybackit)
    if require_fcf_covered and 'FCF-katettu' in df_filtered.columns:
        df_filtered = df_filtered[df_filtered['FCF-katettu'] == "✅"]

    # 9. Hakusuodatin
    if search_query:
        q = search_query.lower()
        mask = (
            df_filtered['Symboli'].astype(str).str.lower().str.contains(q, regex=False, na=False) |
            df_filtered['Nimi'].astype(str).str.lower().str.contains(q, regex=False, na=False) |
            df_filtered['Alue'].astype(str).str.lower().str.contains(q, regex=False, na=False)
        )
        if 'Sektori' in df_filtered.columns:
            mask = mask | df_filtered['Sektori'].astype(str).str.lower().str.contains(q, regex=False, na=False)
        df_filtered = df_filtered[mask]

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
    st.caption(
        "Etsi tilapäisesti pudonneet laatuyhtiöt S&P 500:sta ja Pohjoismaista. "
        "4-pilarin synteesipisteytys: 25 % Arvostus (P/E & EV/EBIT) + 25 % ROE + 25 % FCF Yield + 25 % FCF-katettu omistajapalautus."
    )

    # Sivupalkin asetukset & suodattimet
    with st.sidebar:
        st.header("⚙️ Suodattimet")

        selected_markets = st.multiselect(
            "Valitse markkinat:",
            options=["USA (S&P 500)", "Suomi", "Ruotsi", "Tanska", "Norja"],
            default=["USA (S&P 500)", "Suomi", "Ruotsi", "Tanska", "Norja"]
        )

        # Täytetään dynaamisesti kun skannattu data on ladattu
        sector_placeholder = st.empty()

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
        st.subheader("🛡️ Arvoansa-suodattimet")
        max_ev_ebit = st.slider(
            "Maksimi EV/EBIT:",
            min_value=5.0,
            max_value=50.0,
            value=50.0,
            step=1.0,
            help="Taseoikaistu arvostus (50 = ei rajoitusta). Esim. alle 15–20 karsii kalliit ja velkaiset yhtiöt."
        )
        min_fcf_yield = st.slider(
            "Minimi FCF Yield (%):",
            min_value=-10.0,
            max_value=15.0,
            value=0.0,
            step=0.5,
            help="Karsii negatiivisen vapaan kassavirran yhtiöt. Rahoitussektorin puuttuvat arvot ('-') sallitaan ellei kassavirtasuoja ole päällä."
        )
        max_net_debt_ebitda = st.slider(
            "Maksimi Nettovelka / EBITDA:",
            min_value=0.0,
            max_value=10.0,
            value=4.0,
            step=0.5,
            help="Karsii raskaasti velkaantuneet yhtiöt (10 = ei rajoitusta). Nettokassaiset (< 0) pääsevät aina läpi."
        )
        require_fcf_covered = st.checkbox(
            "Vain FCF-katetut (FCF ≥ Osinko + Buyback)",
            value=False,
            help="Tiukka kassavirtasuoja: kelpuuttaa vain yhtiöt, joiden vapaa kassavirta kattaa täysin osingot ja omien ostot (✅)."
        )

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
        snapshot_available = has_snapshot()
        current_mode = st.session_state.get("data_source_mode", "snapshot" if snapshot_available else "live")

        if st.button("⚡ Live-päivitys nyt (nopea haku)", use_container_width=True, help="Hakee tuoreimmat kurssit ja tunnusluvut suoraan Yahoo Financesta 1-kutsun pikatilassa (~30–60 s)."):
            st.cache_data.clear()
            st.session_state.pop("ai_analyses", None)
            st.session_state["data_source_mode"] = "live"
            st.rerun()

        if snapshot_available and current_mode == "live":
            if st.button("📦 Palaa päivän pikadataan", use_container_width=True, help="Lataa GitHub Actionsin päivittäin esilaskeman täyden datan (< 1 s, sis. omien ostot & tarkka P/E 28)."):
                st.session_state["data_source_mode"] = "snapshot"
                st.rerun()

    if not selected_markets:
        st.info("Valitse vähintään yksi markkina vasemman reunan sivupalkista.")
        st.stop()

    # Ladataan data: ensisijaisesti päivittäinen esiskannaus (<1 s), tai pyydettäessä nopea live-skannaus
    df_raw = pd.DataFrame()
    scan_summary = None

    use_snapshot = snapshot_available and st.session_state.get("data_source_mode", "snapshot") == "snapshot"
    if use_snapshot:
        snap_res = load_snapshot(selected_markets)
        if snap_res is not None:
            df_raw, scan_summary = snap_res

    if scan_summary is None:
        prog_holder = st.empty()
        status_holder = st.empty()
        progress_bar = prog_holder.progress(0.0)
        status_holder.caption("⚡ Käynnistetään nopea live-skannaus (kuolleet symbolit ohitetaan automaattisesti)...")
        try:
            df_raw, scan_summary = run_cached_scan(
                selected_markets,
                fast_mode=True,
                progress_bar=progress_bar,
                status_box=status_holder,
            )
        finally:
            prog_holder.empty()
            status_holder.empty()

    if df_raw.empty:
        st.warning("Ei dataa saatavilla tai valituilta markkinoilta ei löytynyt kohteita.")
        st.stop()

    # Näytetään datan lähde ja tuoreus selkeästi
    updated_ts = scan_summary.get("updated_at_utc") or ""
    if updated_ts:
        try:
            dt_utc = datetime.fromisoformat(updated_ts.replace("Z", "+00:00"))
            ts_label = dt_utc.strftime("%d.%m.%Y klo %H:%M UTC")
        except Exception:
            ts_label = updated_ts
    else:
        ts_label = "juuri nyt"

    if scan_summary.get("source") == "snapshot":
        st.caption(f"⚡ **Päivän pikadata** (päivitetty {ts_label} · täysi skannaus, sis. omien ostot & P/E 28)")
    else:
        mode_txt = "nopea 1-kutsun haku" if scan_summary.get("mode") == "fast" else "täysi haku"
        st.caption(f"🔴 **Live-data** (päivitetty {ts_label} · {mode_txt})")

    # Täytetään sektorisuodatin ladatuista sektoreista (tyhjä = kaikki sektorit)
    available_sectors = sorted(df_raw['Sektori'].dropna().unique().tolist()) if 'Sektori' in df_raw.columns else []
    selected_sectors = sector_placeholder.multiselect(
        "Valitse sektorit (tyhjä = kaikki):",
        options=available_sectors,
        default=[],
        placeholder="Kaikki sektorit",
    )

    filter_kwargs = dict(
        selected_sectors=selected_sectors,
        max_ev_ebit=max_ev_ebit,
        min_fcf_yield=min_fcf_yield,
        max_net_debt_ebitda=max_net_debt_ebitda,
        require_fcf_covered=require_fcf_covered,
    )

    # Suodatetaan käyttäjän säätimien mukaan (ennen hakukenttää mittareita varten)
    df_criteria = apply_filters(df_raw, min_mcap, min_drop_ath, max_pe27, min_roe, **filter_kwargs)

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
    st.subheader("📋 Pörssiseula – Valitse osake nähdäksesi AI-yhteenvedon, ennusterevisiot ja uutiset")

    search_query = st.text_input("🔍 Etsi osaketta nimellä, symbolilla, maalla tai sektorilla:", placeholder="Esim. Novo, Adobe, Suomi, Technology...")
    df_filtered = apply_filters(df_raw, min_mcap, min_drop_ath, max_pe27, min_roe, search_query=search_query, **filter_kwargs)

    # Interaktiivinen taulukko rivivalinnalla
    event = st.dataframe(
        df_filtered,
        use_container_width=True,
        hide_index=True,
        on_select="rerun",
        selection_mode="single-row",
        column_config={
            "Symboli": st.column_config.TextColumn("Symboli", width="small"),
            "Sektori": st.column_config.TextColumn("Sektori"),
            "Synteesi (0-100)": st.column_config.ProgressColumn(
                "Synteesi 🏆",
                min_value=0,
                max_value=100,
                format="%.1f",
                help="25% Arvostus (P/E & EV/EBIT) + 25% ROE + 25% FCF Yield + 25% FCF-katettu omistajapalautus"
            ),
            "ATH Dippi (%)": st.column_config.NumberColumn("ATH Dippi 🔻", format="%.1f %%"),
            "52v Dippi (%)": st.column_config.NumberColumn("52v Dippi", format="%.1f %%"),
            "Omistajille TTM (%)": st.column_config.NumberColumn("Omistajille 🎁", format="%.2f %%"),
            "Fwd P/E 27": st.column_config.TextColumn("P/E 27 ⚡"),
            "Fwd P/E 28": st.column_config.TextColumn("P/E 28 🔮"),
            "EV/EBIT": st.column_config.TextColumn("EV/EBIT ⚖️"),
            "FCF Yield (%)": st.column_config.TextColumn("FCF Yield 💵"),
            "FCF-katettu": st.column_config.TextColumn("FCF-suoja 🛡️", width="small"),
            "Nettovelka/EBITDA": st.column_config.TextColumn("Nettovelka/EBITDA"),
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
    # 6. YHTIÖKOHTAINEN AI-SYVÄANALYYSI, ENNUSTETUULET JA UUTISET
    # -------------------------------------------------------------

    if selected_ticker and selected_ticker != "(Valitse taulukosta tai valitse tästä valikosta)":
        st.divider()

        # Etsitään valitun osakkeen rivitiedot taulukosta
        selected_row = df_filtered[df_filtered['Symboli'] == selected_ticker].iloc[0] if not df_filtered[df_filtered['Symboli'] == selected_ticker].empty else None

        st.markdown(f"## 🤖 AI-Yhteenveto & Talousanalyysi: **{selected_ticker}** ({selected_row['Nimi'] if selected_row is not None else ''})")

        with st.spinner(f"Haetaan yhtiön {selected_ticker} talousluvut, ennusterevisiot ja tuoreet uutiset..."):
            deep_data = get_company_deep_dive(selected_ticker, fallback_row=selected_row)

        if not deep_data:
            st.error(f"Yhtiön {selected_ticker} tarkempia tietoja ei voitu noutaa.")
        else:
            st.caption(
                f"Sektori: **{deep_data['sector']}** · Ennusterevisiot (30–90 pv): **{deep_data.get('revision_signal', '-')}** "
                f"· Nettovelka/EBITDA: **{deep_data.get('net_debt_ebitda', '-')}x** · FCF-suoja: **{deep_data.get('fcf_covered', '-')}**"
            )

            # Päämittarit kortteina
            mcol1, mcol2, mcol3, mcol4, mcol5, mcol6 = st.columns(6)
            mcol1.metric("Nykykurssi", f"{deep_data['price']} {deep_data['currency']}")
            mcol2.metric("Fwd P/E 27", str(deep_data['fwd_pe']))
            mcol3.metric("EV/EBIT", str(deep_data.get('ev_ebit', '-')))
            fcf_disp = f"{deep_data['fcf_yield']} %" if _is_number(deep_data.get('fcf_yield')) else "-"
            mcol4.metric("FCF Yield", fcf_disp)
            mcol5.metric("ROE", f"{round(deep_data['roe']*100, 1)} %" if deep_data['roe'] else "-")
            mcol6.metric("Omistajapalautus", f"{deep_data['total_yield']} %")

            # Välilehdet: 1. AI-Yhteenveto | 2. 3v Taloushistoria | 3. 2v Ennusteet & Revisiot | 4. Tuoreet uutiset
            news_count = len(deep_data.get('news') or [])
            tab1, tab2, tab3, tab4 = st.tabs([
                "💡 AI-Analyysi",
                "📊 3v Talousluvut",
                "🔮 2v Ennusteet & Revisiot",
                f"📰 Tuoreet uutiset ({news_count})",
            ])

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

                st.markdown(f"#### 📈 Tulosennusteiden trendi ja revisiot (30–90 pv) — {deep_data.get('revision_signal', '')}")
                df_rev = deep_data.get('df_revisions')
                if df_rev is not None and not df_rev.empty:
                    st.dataframe(df_rev, use_container_width=True, hide_index=True)
                else:
                    st.info("Analyytikoiden 30–90 pv ennusterevisiodataa ei ole saatavilla tälle yhtiölle.")

            with tab4:
                st.markdown("#### 📰 Yhtiön tuoreimmat uutiset (Yahoo Finance)")
                news_list = deep_data.get('news') or []
                if news_list:
                    for item in news_list:
                        title_md = f"[{item['title']}]({item['url']})" if item.get('url') else item['title']
                        st.markdown(f"**{item['date']}** · *{item['publisher']}* — {title_md}")
                        if item.get('summary'):
                            st.caption(item['summary'])
                else:
                    st.info("Tuoreita uutisia ei löytynyt tälle yhtiölle Yahoo Financesta.")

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

