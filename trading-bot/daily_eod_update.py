"""
daily_eod_update.py
Daily end-of-day update for the Nifty 500 + Momentum 50 universe.

Steps:
  1. Get the NSE Bhavcopy (sec_bhavdata_full_DDMMYYYY.csv) for the target date.
     For today, keep retrying until PUBLISH_DEADLINE (IST) if NSE hasn't published yet.
  2. Check the file: minimum row count and universe coverage. Abort before writing if it fails.
  3. Read each symbol's latest stored close before the target date (one query).
  4. Compare Bhavcopy PREV_CLOSE with the stored close. A variance above 0.5% is flagged
     as a possible corporate action.
  5. Log flagged symbols to corporate_action_logs and re-fetch 1.5 years of candles for
     them from Angel One. Refetched candles are validated before saving.
  6. Validate Bhavcopy rows (OHLC consistency, positive prices, volume) and upsert only the
     valid ones. Large one-day moves are logged as warnings but still saved.
  7. Compute the 200 EMA, print a summary, save ema200_<date>.csv, and write every problem
     to data_quality_log.

Exit codes:
  0 = finished (holiday or weekend exits are also 0)
  1 = failed (Bhavcopy unavailable, file failed checks, login failed, or an unexpected error)

Usage:
  python daily_eod_update.py                 # target = today (IST)
  python daily_eod_update.py --date 2026-11-27

Put database settings and credentials in a .env file next to this script (never in the code).
"""

import io
import os
import sys
import time
import argparse
import logging
from contextlib import contextmanager
from datetime import datetime, date, timedelta, timezone

import requests
import pandas as pd
import pyotp
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from SmartApi import SmartConnect

load_dotenv()  # reads .env from the current directory

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler()],
)
logger = logging.getLogger("daily_eod")

IST = timezone(timedelta(hours=5, minutes=30))


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------
def require_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is not set (check your .env file).")
    return value


NEON_DB_URL = require_env("NEON_DB_URL")
ANGEL_API_KEY = require_env("ANGEL_API_KEY")
ANGEL_CLIENT_CODE = require_env("ANGEL_CLIENT_CODE")
ANGEL_PIN = require_env("ANGEL_PIN")
ANGEL_TOTP_SECRET = require_env("ANGEL_TOTP_SECRET")

# NSE trading holidays (weekday closures). Fill in from NSE's holiday list each year.
# Holidays are also detected automatically when no Bhavcopy is published for a past date.
NSE_HOLIDAYS = set()  # e.g. {date(2026, 1, 26), date(2026, 3, 3)}

PUBLISH_DEADLINE = datetime.strptime("22:00", "%H:%M").time()  # IST; give up waiting after this
POLL_INTERVAL = 10 * 60                  # seconds between Bhavcopy retries (today only)
MIN_BHAV_ROWS = 1000                     # fewer rows than this = truncated or wrong file
MIN_UNIVERSE_COVERAGE = 0.95             # share of universe symbols that must appear in Bhavcopy
LARGE_MOVE_PCT = 20.0                    # one-day move above this is logged as a warning
PRICE_TOLERANCE_PCT = 0.5                # Angel close vs Bhavcopy close tolerance for the cross-check

CORP_ACTION_THRESHOLD_PCT = 0.5
CORP_ACTION_REASON = "Split / Bonus / Corporate Action (>0.5% variance)"
EMA_SPAN = 200
HISTORY_DAYS = 550                       # ~1.5 years of calendar days
MIN_REQUEST_INTERVAL = 0.5               # seconds between Angel One requests
RATE_LIMIT_BACKOFF = [30, 60, 90, 120]
MAX_RATE_LIMIT_HITS = 5
MAX_ERROR_RETRIES = 3
RATE_LIMIT_KEYWORDS = ("access denied", "access rate", "rate limit", "too many")

NSE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
}


class BhavcopyUnavailable(Exception):
    """Raised when today's Bhavcopy is still missing at the publish deadline."""


class BhavcopyInvalid(Exception):
    """Raised when the Bhavcopy file fails the size or coverage checks."""


# ---------------------------------------------------------
# DATABASE HELPERS
# ---------------------------------------------------------
def db_connect():
    return psycopg2.connect(
        NEON_DB_URL,
        keepalives=1,
        keepalives_idle=30,
        keepalives_interval=10,
        keepalives_count=5,
    )


@contextmanager
def db():
    """Opens a fresh connection, commits on success, rolls back on error, always closes."""
    conn = db_connect()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_quality_table(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS data_quality_log (
                id SERIAL PRIMARY KEY,
                check_date DATE NOT NULL,
                symbol VARCHAR(30),
                severity VARCHAR(10) NOT NULL,   -- REJECT, WARN or ERROR
                issue TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_dq_date ON data_quality_log (check_date DESC);
        """)


def write_quality_log(conn, target, issues):
    """Replaces this date's entries, so reruns don't duplicate them. issues = [(symbol, severity, text)]."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM data_quality_log WHERE check_date = %s", (target,))
        if issues:
            execute_values(
                cur,
                "INSERT INTO data_quality_log (check_date, symbol, severity, issue) VALUES %s",
                [(target, sym, sev, text) for sym, sev, text in issues],
            )


def load_universe(conn):
    """Returns {symbol: angel_token} for every instrument in the universe."""
    with conn.cursor() as cur:
        cur.execute("SELECT symbol, angel_token FROM instruments")
        return dict(cur.fetchall())


def load_prev_closes(conn, target):
    """One query: latest stored close per symbol, strictly before the target date."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (symbol) symbol, trade_date, close
            FROM daily_candles
            WHERE trade_date < %s AND trade_date >= %s
            ORDER BY symbol, trade_date DESC
            """,
            (target, target - timedelta(days=15)),
        )
        return {sym: (tdate, float(close)) for sym, tdate, close in cur.fetchall()}


def bulk_upsert_candles(conn, rows):
    if not rows:
        return
    # ON CONFLICT cannot touch the same row twice in one statement.
    unique_rows = list({(r[0], r[1]): r for r in rows}.values())
    query = """
    INSERT INTO daily_candles (symbol, trade_date, open, high, low, close, volume)
    VALUES %s
    ON CONFLICT (symbol, trade_date) DO UPDATE SET
        open = EXCLUDED.open,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        close = EXCLUDED.close,
        volume = EXCLUDED.volume;
    """
    with conn.cursor() as cur:
        execute_values(cur, query, unique_rows, page_size=5000)


def log_corporate_actions(conn, target, flagged):
    """Replaces this date's entries, so reruns don't create duplicates."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM corporate_action_logs WHERE detected_date = %s", (target,))
        if flagged:
            execute_values(
                cur,
                """
                INSERT INTO corporate_action_logs
                    (symbol, detected_date, previous_trade_date, db_prev_close,
                     bhavcopy_prev_close, pct_difference, reason)
                VALUES %s
                """,
                [(sym, target, prev_date, db_close, bhav_prev, pct, CORP_ACTION_REASON)
                 for sym, prev_date, db_close, bhav_prev, pct in flagged],
            )


# ---------------------------------------------------------
# 1. BHAVCOPY DOWNLOAD & WAITING
# ---------------------------------------------------------
def download_bhavcopy(target):
    """
    Returns the Bhavcopy DataFrame indexed by SYMBOL.
    Returns None if NSE has not published the file (HTTP 404).
    Raises requests exceptions for other errors.
    """
    url = f"https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{target:%d%m%Y}.csv"

    session = requests.Session()
    session.headers.update(NSE_HEADERS)
    try:
        session.get("https://www.nseindia.com", timeout=20)   # sets NSE cookies
    except requests.RequestException as e:
        logger.warning(f"NSE homepage warm-up failed (continuing): {e}")

    logger.info(f"Downloading Bhavcopy: {url}")
    resp = session.get(url, timeout=60)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()

    df = pd.read_csv(io.StringIO(resp.text))
    df.columns = df.columns.str.strip()
    df = df.rename(columns={"PREV_CLOS": "PREV_CLOSE"})   # header variant safety
    for col in ["SYMBOL", "SERIES"]:
        df[col] = df[col].astype(str).str.strip()
    for col in ["PREV_CLOSE", "OPEN_PRICE", "HIGH_PRICE", "LOW_PRICE", "CLOSE_PRICE", "TTL_TRD_QNTY"]:
        df[col] = pd.to_numeric(df[col].astype(str).str.strip(), errors="coerce")

    # Prefer the EQ row when a symbol appears in several series.
    df = df.sort_values("SERIES", key=lambda s: s.ne("EQ"), kind="stable")
    df = df.drop_duplicates(subset=["SYMBOL"], keep="first").set_index("SYMBOL")
    return df


def get_bhavcopy(target, is_today):
    """
    Today: retry every POLL_INTERVAL until PUBLISH_DEADLINE, then raise BhavcopyUnavailable.
    Past date: a single attempt. A missing file returns None (holiday or unavailable).
    Network errors on a past date are raised, not treated as holidays.
    """
    deadline = datetime.combine(target, PUBLISH_DEADLINE, tzinfo=IST)
    while True:
        try:
            bhav = download_bhavcopy(target)
            if bhav is not None:
                return bhav
            reason = "not published yet"
        except requests.RequestException as e:
            if not is_today:
                raise
            reason = f"download error: {e}"

        if not is_today:
            return None
        if datetime.now(IST) >= deadline:
            raise BhavcopyUnavailable(
                f"Bhavcopy still unavailable at {PUBLISH_DEADLINE:%H:%M} IST ({reason})")
        logger.info(f"Bhavcopy not ready ({reason}). Retrying in {POLL_INTERVAL // 60} min.")
        time.sleep(POLL_INTERVAL)


def check_bhavcopy_file(bhav, universe):
    """Aborts before any write if the file is truncated or missing too many universe symbols."""
    if len(bhav) < MIN_BHAV_ROWS:
        raise BhavcopyInvalid(f"Bhavcopy has only {len(bhav)} rows (minimum {MIN_BHAV_ROWS}). "
                              f"File may be truncated.")
    matched = [s for s in universe if s in bhav.index]
    coverage = len(matched) / len(universe)
    if coverage < MIN_UNIVERSE_COVERAGE:
        raise BhavcopyInvalid(f"Only {len(matched)}/{len(universe)} universe symbols found in "
                              f"Bhavcopy ({coverage:.1%}; minimum {MIN_UNIVERSE_COVERAGE:.0%}).")
    return matched


# ---------------------------------------------------------
# 2. COMPARE & DETECT CORPORATE ACTIONS
# ---------------------------------------------------------
def detect_corporate_actions(bhav, prev_closes, target, issues):
    """Returns [(symbol, prev_date, db_close, bhav_prev_close, pct_diff)] for >0.5% variance."""
    flagged = []
    stale = []
    for sym, (prev_date, db_close) in prev_closes.items():
        if sym not in bhav.index or db_close <= 0:
            continue
        if prev_date < target - timedelta(days=7):
            stale.append(sym)           # stored data too old to compare reliably
            continue
        bhav_prev = bhav.at[sym, "PREV_CLOSE"]
        if pd.isna(bhav_prev):
            continue
        pct = (float(bhav_prev) - db_close) / db_close * 100
        if abs(pct) > CORP_ACTION_THRESHOLD_PCT:
            pct = max(min(pct, 9999.0), -9999.0)   # fits NUMERIC(8,4)
            flagged.append((sym, prev_date, db_close, round(float(bhav_prev), 2), round(pct, 4)))
    if stale:
        issues.append((None, "WARN", f"{len(stale)} symbols skipped from the corporate action "
                                     f"check: stored data older than 7 days."))
    return flagged


# ---------------------------------------------------------
# 3. CANDLE BUILDING & VALIDATION
# ---------------------------------------------------------
def build_bhav_rows(bhav, target, universe, skip):
    """Builds candle tuples. Values may still be NaN; validate_candles() rejects those."""
    rows = []
    for sym, r in bhav.iterrows():
        if sym not in universe or sym in skip:
            continue
        o, h, l, c, v = r["OPEN_PRICE"], r["HIGH_PRICE"], r["LOW_PRICE"], r["CLOSE_PRICE"], r["TTL_TRD_QNTY"]
        rows.append((
            sym, target,
            None if pd.isna(o) else round(float(o), 2),
            None if pd.isna(h) else round(float(h), 2),
            None if pd.isna(l) else round(float(l), 2),
            None if pd.isna(c) else round(float(c), 2),
            None if pd.isna(v) else int(v),
        ))
    return rows


def candle_problems(row):
    """Returns a list of problems with one candle tuple. Empty list means valid."""
    _, _, o, h, l, c, v = row
    problems = []
    for name, val in (("open", o), ("high", h), ("low", l), ("close", c)):
        if val is None:
            problems.append(f"{name} missing")
        elif val <= 0:
            problems.append(f"{name} not positive ({val})")
    if not problems:
        if h < l:
            problems.append(f"high {h} below low {l}")
        if h < max(o, c):
            problems.append(f"high {h} below open/close")
        if l > min(o, c):
            problems.append(f"low {l} above open/close")
    if v is None:
        problems.append("volume missing")
    elif v < 0:
        problems.append(f"negative volume ({v})")
    return problems


def validate_candles(rows, issues):
    """Splits rows into (valid, rejected_count). Rejections are added to issues as REJECT."""
    valid = []
    rejected = 0
    for row in rows:
        problems = candle_problems(row)
        if problems:
            rejected += 1
            issues.append((row[0], "REJECT", f"{row[1]}: " + "; ".join(problems)))
        else:
            valid.append(row)
    return valid, rejected


def check_large_moves(rows, prev_closes, issues):
    for sym, _, _, _, _, close, _ in rows:
        if sym in prev_closes and prev_closes[sym][1] > 0:
            pct = (close - prev_closes[sym][1]) / prev_closes[sym][1] * 100
            if abs(pct) > LARGE_MOVE_PCT:
                issues.append((sym, "WARN", f"one-day move {pct:+.1f}% (review; saved anyway)"))


# ---------------------------------------------------------
# 4. ANGEL ONE RE-FETCH FOR FLAGGED SYMBOLS
# ---------------------------------------------------------
_last_request_start = 0.0


def throttle():
    global _last_request_start
    wait = MIN_REQUEST_INTERVAL - (time.monotonic() - _last_request_start)
    if wait > 0:
        time.sleep(wait)
    _last_request_start = time.monotonic()


def is_rate_limit(text):
    return any(key in str(text).lower() for key in RATE_LIMIT_KEYWORDS)


def connect_angel():
    smart = SmartConnect(api_key=ANGEL_API_KEY)
    session = smart.generateSession(ANGEL_CLIENT_CODE, ANGEL_PIN, pyotp.TOTP(ANGEL_TOTP_SECRET).now())
    if not session.get("status"):
        raise RuntimeError(f"Angel One login failed: {session}")
    logger.info("Authenticated with Angel One SmartAPI.")
    return smart


def fetch_history(smart, symbol, token, from_str, to_str):
    """Returns (rows, reason). reason is None on success."""
    params = {"exchange": "NSE", "symboltoken": token, "interval": "ONE_DAY",
              "fromdate": from_str, "todate": to_str}
    errors = 0
    rate_hits = 0
    while True:
        try:
            throttle()
            resp = smart.getCandleData(params)
            if resp and resp.get("status") and resp.get("data"):
                rows = [(symbol, c[0].split("T")[0], round(float(c[1]), 2), round(float(c[2]), 2),
                         round(float(c[3]), 2), round(float(c[4]), 2), int(c[5]))
                        for c in resp["data"]]
                return rows, None
            msg = str((resp or {}).get("message") or "empty response")
            if is_rate_limit(msg):
                kind, detail = "rate", msg
            elif resp and resp.get("status"):
                return [], f"no candle data: {msg}"
            else:
                kind, detail = "error", msg
        except Exception as e:
            if is_rate_limit(e):
                kind, detail = "rate", str(e)
            else:
                kind, detail = "error", f"{type(e).__name__}: {e}"

        if kind == "rate":
            rate_hits += 1
            if rate_hits > MAX_RATE_LIMIT_HITS:
                return [], f"rate limited, giving up: {detail}"
            wait = RATE_LIMIT_BACKOFF[min(rate_hits - 1, len(RATE_LIMIT_BACKOFF) - 1)]
            logger.warning(f"[{symbol}] Rate limited; sleeping {wait}s...")
            time.sleep(wait)
        else:
            errors += 1
            if errors >= MAX_ERROR_RETRIES:
                return [], f"failed after {MAX_ERROR_RETRIES} attempts: {detail}"
            time.sleep(errors * 2.0)


def refetch_histories(universe, symbols, target, bhav_close, issues):
    """
    Re-fetches 1.5 years of candles for flagged symbols.
    Each stock's candles are validated, cross-checked against Bhavcopy's close for the target
    date, and saved as soon as they pass. Returns the list of failed symbols.
    """
    from_str = (target - timedelta(days=HISTORY_DAYS)).strftime("%Y-%m-%d 09:00")
    to_str = target.strftime("%Y-%m-%d 15:30")

    smart = connect_angel()
    failed = []
    try:
        for sym in sorted(symbols):
            rows, reason = fetch_history(smart, sym, universe[sym], from_str, to_str)
            if reason is not None:
                failed.append((sym, reason))
                issues.append((sym, "ERROR", f"re-fetch failed: {reason}"))
                logger.warning(f"[{sym}] re-fetch FAILED: {reason}")
                continue

            valid, rejected = validate_candles(rows, issues)
            if rejected:
                logger.warning(f"[{sym}] {rejected} re-fetched candles rejected by validation.")

            target_rows = [r for r in valid if r[1] == target]
            if not target_rows:
                issues.append((sym, "WARN", f"re-fetch has no candle for {target}"))
            elif sym in bhav_close and not pd.isna(bhav_close[sym]):
                angel_close = target_rows[0][5]
                diff = abs(angel_close - bhav_close[sym]) / bhav_close[sym] * 100
                if diff > PRICE_TOLERANCE_PCT:
                    issues.append((sym, "WARN",
                                   f"re-fetch close {angel_close} vs Bhavcopy {bhav_close[sym]} "
                                   f"({diff:.2f}% apart)"))

            with db() as conn:
                bulk_upsert_candles(conn, valid)
            logger.info(f"[{sym}] re-fetched and saved {len(valid)} candles.")
    finally:
        try:
            smart.terminateSession(ANGEL_CLIENT_CODE)
        except Exception:
            pass
    return failed


# ---------------------------------------------------------
# 5. 200 EMA CHECK
# ---------------------------------------------------------
def ema_check(target, issues):
    start = target - timedelta(days=HISTORY_DAYS)
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT symbol, trade_date, close FROM daily_candles
                WHERE trade_date >= %s AND trade_date <= %s
                ORDER BY symbol, trade_date
                """,
                (start, target),
            )
            rows = cur.fetchall()

    df = pd.DataFrame(rows, columns=["symbol", "trade_date", "close"])
    df["close"] = df["close"].astype(float)

    results = []
    insufficient = []
    for sym, g in df.groupby("symbol"):
        closes = g["close"].reset_index(drop=True)
        if len(closes) < EMA_SPAN:
            insufficient.append(sym)
            continue
        ema = closes.ewm(span=EMA_SPAN, adjust=False).mean()
        last_close, last_ema = closes.iloc[-1], ema.iloc[-1]
        prev_above = closes.iloc[-2] > ema.iloc[-2]
        is_above = last_close > last_ema
        is_current = g["trade_date"].iloc[-1] == target
        results.append({
            "symbol": sym,
            "last_date": g["trade_date"].iloc[-1],
            "close": round(last_close, 2),
            "ema200": round(last_ema, 2),
            "above_ema200": bool(is_above),
            "crossed_above_today": bool(is_above and not prev_above),
            "crossed_below_today": bool((not is_above) and prev_above),
            "is_current": bool(is_current),
        })
        if not is_current:
            issues.append((sym, "WARN", f"no candle for {target}; EMA200 uses older data"))

    if insufficient:
        issues.append((None, "WARN", f"{len(insufficient)} symbols have fewer than {EMA_SPAN} "
                                     f"candles; no EMA200 calculated."))

    res = pd.DataFrame(results)
    out_path = f"ema200_{target:%Y%m%d}.csv"
    if not res.empty:
        res.sort_values("symbol").to_csv(out_path, index=False)
    return res, insufficient, out_path


# ---------------------------------------------------------
# MAIN
# ---------------------------------------------------------
def run(target, today):
    issues = []   # (symbol, severity, text) -> data_quality_log
    try:
        if target > today:
            raise ValueError(f"Target date {target} is in the future.")
        if target.weekday() >= 5:
            logger.info(f"{target} is a weekend. Nothing to do.")
            return 0
        if target in NSE_HOLIDAYS:
            logger.info(f"{target} is in NSE_HOLIDAYS. Nothing to do.")
            return 0

        logger.info(f"=== EOD update for {target} ===")

        with db() as conn:
            init_quality_table(conn)
            universe = load_universe(conn)
            prev_closes = load_prev_closes(conn, target)

        bhav = get_bhavcopy(target, is_today=(target == today))
        if bhav is None:
            logger.info(f"No Bhavcopy published for {target} (holiday, or not available). Nothing to do.")
            return 0

        matched = check_bhavcopy_file(bhav, universe)
        bhav = bhav[bhav.index.isin(list(universe.keys()))]
        logger.info(f"Bhavcopy rows for universe: {len(bhav)} of {len(universe)} symbols.")

        missing = sorted(set(universe) - set(matched))
        if missing:
            issues.append((None, "WARN", f"{len(missing)} universe symbols missing from Bhavcopy: "
                                         f"{', '.join(missing)}"))
            for sym in missing:
                issues.append((sym, "WARN", "not in Bhavcopy; no candle saved for this date"))

        # Corporate action detection
        flagged = detect_corporate_actions(bhav, prev_closes, target, issues)
        affected = {f[0] for f in flagged}
        logger.info(f"Corporate action candidates (>{CORP_ACTION_THRESHOLD_PCT}%): {len(affected)} "
                    f"{sorted(affected) if affected else ''}")
        with db() as conn:
            log_corporate_actions(conn, target, flagged)

        # Validate and save today's candles for unaffected symbols
        rows = build_bhav_rows(bhav, target, universe, skip=affected)
        valid, rejected = validate_candles(rows, issues)
        check_large_moves(valid, prev_closes, issues)
        with db() as conn:
            bulk_upsert_candles(conn, valid)
        logger.info(f"Upserted {len(valid)} candles from Bhavcopy; rejected {rejected}.")

        # Re-fetch flagged symbols
        refetch_failed = []
        if affected:
            bhav_close = bhav["CLOSE_PRICE"].to_dict()
            refetch_failed = refetch_histories(universe, affected, target, bhav_close, issues)

        # EMA 200 check
        res, insufficient, out_path = ema_check(target, issues)

        logger.info("=" * 60)
        logger.info(f"EOD summary for {target}")
        logger.info(f"  Candles upserted from Bhavcopy : {len(valid)}")
        logger.info(f"  Rejected by validation         : {rejected}")
        logger.info(f"  Corporate action flags         : {len(affected)}")
        logger.info(f"  Re-fetch failures              : {len(refetch_failed)}")
        for sym, reason in refetch_failed:
            logger.info(f"    - {sym}: {reason}")
        if not res.empty:
            current = res[res["is_current"]]
            logger.info(f"  Symbols with EMA200            : {len(res)} "
                        f"({len(current)} with today's close)")
            logger.info(f"  Above 200 EMA                  : {int(res['above_ema200'].sum())}")
            logger.info(f"  Below 200 EMA                  : {int((~res['above_ema200']).sum())}")
            ups = res[res["crossed_above_today"]]["symbol"].tolist()
            downs = res[res["crossed_below_today"]]["symbol"].tolist()
            logger.info(f"  Crossed ABOVE 200 EMA today    : {len(ups)} {ups if ups else ''}")
            logger.info(f"  Crossed BELOW 200 EMA today    : {len(downs)} {downs if downs else ''}")
        logger.info(f"  Full EMA table saved to        : {out_path}")
        logger.info(f"  Data-quality entries           : {len(issues)} (see data_quality_log)")
        logger.info("=" * 60)
        return 0

    except BhavcopyUnavailable as e:
        logger.error(f"FAILED: {e}")
        issues.append((None, "ERROR", str(e)))
        return 1
    except BhavcopyInvalid as e:
        logger.error(f"FAILED: Bhavcopy rejected, nothing was written. {e}")
        issues.append((None, "ERROR", f"Bhavcopy rejected: {e}"))
        return 1
    except Exception:
        logger.exception("FAILED with an unexpected error.")
        issues.append((None, "ERROR", "unexpected error; see run log"))
        return 1
    finally:
        if issues:
            try:
                with db() as conn:
                    init_quality_table(conn)
                    write_quality_log(conn, target, issues)
            except Exception as e:
                logger.error(f"Could not write data_quality_log: {e}")


def main():
    ap = argparse.ArgumentParser(description="Daily EOD update")
    ap.add_argument("--date", help="Target trading date, YYYY-MM-DD (default: today in IST)")
    args = ap.parse_args()

    today = datetime.now(IST).date()
    target = date.fromisoformat(args.date) if args.date else today
    return run(target, today)


if __name__ == "__main__":
    sys.exit(main())