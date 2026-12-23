"""
Päivittäinen taustaskanneri (GitHub Actions / CLI).
Skannaa S&P 500 + Pohjoismaat täydellä tarkkuudella (ml. omien ostot & Fwd P/E 28)
ja tallentaa valmiin pikadatan tiedostoihin data/scan_snapshot.csv ja data/scan_meta.json,
jotta Streamlit-sovellus aukeaa ~1 sekunnissa.
"""

import json
import os
import sys
import time
from datetime import datetime, timezone

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import app  # noqa: E402

MIN_REQUIRED_COMPANIES = 100


def generate_snapshot(
    markets=None,
    fast_mode=False,
    csv_path=app.SNAPSHOT_CSV_PATH,
    meta_path=app.SNAPSHOT_META_PATH,
    min_required=MIN_REQUIRED_COMPANIES,
):
    """Ajaa skannauksen ja tallentaa tulokset CSV + JSON -tiedostoihin."""
    target_markets = list(markets) if markets else list(app.ALL_MARKETS)
    t0 = time.time()

    all_records = []
    seen_symbols = set()
    per_market_stats = []

    for region in target_markets:
        m_start = time.time()
        tickers, used_fallback = app._get_market_tickers(region)
        print(f"[{region}] Aloitetaan skannaus: {len(tickers)} kohdetta (varalista={used_fallback})...", flush=True)

        records, stats = app._execute_market_scan(
            region,
            tickers,
            used_fallback=used_fallback,
            fast_mode=fast_mode,
        )
        per_market_stats.append(stats)

        for rec in records:
            sym = rec.get("Symboli")
            if sym not in seen_symbols:
                seen_symbols.add(sym)
                all_records.append(rec)

        elapsed_m = round(time.time() - m_start, 1)
        print(
            f"[{region}] Valmis {elapsed_m}s: analysoitu {stats['analyzed']}/{stats['targets']} "
            f"(kuolleita ohitettu: {stats.get('skipped_dead', 0)}, "
            f"ei dataa yht: {stats['no_data']}, rate limit: {stats['rate_limited']}, virheet: {stats['errors']})",
            flush=True,
        )

    if len(all_records) < min_required:
        raise RuntimeError(
            f"Liian vähän analysoituja yhtiöitä ({len(all_records)} < {min_required}); "
            "ei ylikirjoiteta aiempaa pikadataa."
        )

    df = app.build_scored_dataframe(all_records)
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    df.to_csv(csv_path, index=False, encoding="utf-8")

    total_elapsed = round(time.time() - t0, 1)
    meta = {
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "mode": "fast" if fast_mode else "full",
        "duration_seconds": total_elapsed,
        "total_targets": sum(s["targets"] for s in per_market_stats),
        "total_analyzed": len(df),
        "total_no_data": sum(s["no_data"] for s in per_market_stats),
        "total_skipped_dead": sum(s.get("skipped_dead", 0) for s in per_market_stats),
        "total_rate_limited": sum(s["rate_limited"] for s in per_market_stats),
        "total_errors": sum(s["errors"] for s in per_market_stats),
        "per_market": per_market_stats,
    }
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

    print(
        f"\nPikadata tallennettu ({total_elapsed}s): {len(df)} yhtiötä -> {csv_path}",
        flush=True,
    )
    return df, meta


if __name__ == "__main__":
    fast_flag = "--fast" in sys.argv
    generate_snapshot(fast_mode=fast_flag)
