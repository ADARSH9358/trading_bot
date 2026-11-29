
"""
daily_eod_update.py

Daily EOD updater:
- Nifty 500 + Nifty 500 Momentum 50 stocks
- ETFs
- NSE indices
- Corporate-action candidate detection
- Angel One historical fallback
- EMA 200 export
- Raw NSE file archive and format validation

Schedule:
    Monday-Friday at 20:00 IST using Windows Task Scheduler.

Retry:
    Every 10 minutes until 22:00 IST for today's NSE reports.

Database tables used:
    instruments
    daily_candles
    external_market_instruments
    external_daily_candles
    corporate_action_logs
    data_quality_log

No changes are made to the existing market-data table schemas.
"""

import argparse
import hashlib
import io
import logging
import os
import re
import sys
import time
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyotp
import psycopg2
import requests
from dotenv import load_dotenv
from psycopg2.extras import execute_values
from SmartApi import SmartConnect


# ---------------------------------------------------------
# ENVIRONMENT
# ---------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

IST = timezone(timedelta(hours=5, minutes=30))


def require_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"Environment variable {name} is missing from .env"
        )
    return value


NEON_DB_URL = require_env("NEON_DB_URL")

ANGEL_API_KEY = require_env("ANGEL_API_KEY")
ANGEL_CLIENT_CODE = require_env("ANGEL_CLIENT_CODE")
ANGEL_PIN = require_env("ANGEL_PIN")
ANGEL_TOTP_SECRET = require_env("ANGEL_TOTP_SECRET")


# ---------------------------------------------------------
# LOGGING
# ---------------------------------------------------------

LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(
            LOG_DIR / "daily_eod_update.log",
            encoding="utf-8"
        ),
    ],
)

logger = logging.getLogger("daily_eod")


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

# Windows Task Scheduler starts this script at 8 PM.
START_TIME = "20:00"

# Retry until 10 PM IST.
PUBLISH_DEADLINE = datetime.strptime("22:00", "%H:%M").time()

POLL_INTERVAL = 10 * 60

MIN_BHAV_ROWS = 1000
MIN_UNIVERSE_COVERAGE = 0.95

CORP_ACTION_THRESHOLD_PCT = 0.5
CORP_ACTION_REASON = "Possible corporate action: PREV_CLOSE variance > 0.5%"

PRICE_TOLERANCE_PCT = 0.5
LARGE_MOVE_PCT = 20.0

EMA_SPAN = 200
HISTORY_DAYS = 550

MIN_REQUEST_INTERVAL = 0.5
RATE_LIMIT_BACKOFF = [30, 60, 90, 120]
MAX_RATE_LIMIT_HITS = 5
MAX_ERROR_RETRIES = 3

RATE_LIMIT_KEYWORDS = (
    "access denied",
    "access rate",
    "rate limit",
    "too many",
)

# Keep this list updated from the official NSE holiday calendar.
NSE_HOLIDAYS = set()

# Store raw NSE files so that format changes can be investigated.
RAW_DIR = BASE_DIR / "raw_nse_files"
RAW_DIR.mkdir(exist_ok=True)

OUTPUT_DIR = BASE_DIR / "output"
OUTPUT_DIR.mkdir(exist_ok=True)

# Set True only after validating Angel One historical adjustment
# behaviour for your instruments and data.
#
# When False:
#   - Angel One history is downloaded and validated.
#   - The target-day close is cross-checked.
#   - Historical candles are NOT automatically overwritten.
#
# When True:
#   - The complete validated 550-day Angel One history is upserted
#     only after the target-day close passes the cross-check.
# ALLOW_ANGEL_HISTORY_OVERWRITE = (
#     os.getenv("ALLOW_ANGEL_HISTORY_OVERWRITE", "false").lower() == "true"
# )

ALLOW_ANGEL_HISTORY_OVERWRITE=True


NSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0 Safari/537.36"
    ),
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
}


class BhavcopyUnavailable(Exception):
    pass


class BhavcopyInvalid(Exception):
    pass


class IndexDataInvalid(Exception):
    pass


# ---------------------------------------------------------
# DATABASE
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
                severity VARCHAR(10) NOT NULL,
                issue TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );

            CREATE INDEX IF NOT EXISTS idx_dq_date
            ON data_quality_log (check_date DESC);
        """)


def write_quality_log(conn, target, issues):
    with conn.cursor() as cur:

        cur.execute(
            "DELETE FROM data_quality_log WHERE check_date = %s",
            (target,)
        )

        if issues:
            execute_values(
                cur,
                """
                INSERT INTO data_quality_log
                    (check_date, symbol, severity, issue)
                VALUES %s
                """,
                [
                    (target, sym, severity, message)
                    for sym, severity, message in issues
                ],
            )


# ---------------------------------------------------------
# LOAD STOCK AND EXTERNAL INSTRUMENT UNIVERSES
# ---------------------------------------------------------

def load_universe(conn):
    """
    Source of truth for stocks is the instruments table.
    Returns:
        {symbol: angel_token}
    """

    with conn.cursor() as cur:
        cur.execute("""
            SELECT symbol, angel_token
            FROM instruments
            WHERE is_nifty500 = TRUE
               OR is_momentum50 = TRUE
        """)

        rows = cur.fetchall()

    return {
        str(symbol).strip().upper(): token
        for symbol, token in rows
    }


def load_external_instruments(conn):
    """
    Loads ETFs and indices from external_market_instruments.

    Expected instrument_type values:
        ETF
        INDEX

    Returns:
        etfs   = {instrument_code: instrument_details}
        indices = {instrument_code: instrument_details}
    """

    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                instrument_code,
                instrument_name,
                instrument_type,
                exchange,
                angel_token
            FROM external_market_instruments
            WHERE UPPER(instrument_type) IN ('ETF', 'INDEX')
        """)

        rows = cur.fetchall()

    etfs = {}
    indices = {}

    for code, name, instrument_type, exchange, token in rows:

        details = {
            "code": str(code).strip().upper(),
            "name": str(name).strip(),
            "type": str(instrument_type).strip().upper(),
            "exchange": exchange,
            "angel_token": token,
        }

        if details["type"] == "ETF":
            etfs[details["code"]] = details

        elif details["type"] == "INDEX":
            indices[details["code"]] = details

    return etfs, indices


# ---------------------------------------------------------
# LOAD PREVIOUS CLOSES
# ---------------------------------------------------------

def load_prev_stock_closes(conn, target):
    """
    Latest daily_candles close before target date.
    """

    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (symbol)
                symbol,
                trade_date,
                close
            FROM daily_candles
            WHERE trade_date < %s
              AND trade_date >= %s
            ORDER BY symbol, trade_date DESC
        """, (target, target - timedelta(days=15)))

        rows = cur.fetchall()

    return {
        sym: (trade_date, float(close))
        for sym, trade_date, close in rows
    }


def load_prev_external_closes(conn, target):
    """
    Latest external_daily_candles close before target date.
    """

    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (instrument_code)
                instrument_code,
                trade_date,
                close
            FROM external_daily_candles
            WHERE trade_date < %s
              AND trade_date >= %s
            ORDER BY instrument_code, trade_date DESC
        """, (target, target - timedelta(days=15)))

        rows = cur.fetchall()

    return {
        code: (trade_date, float(close))
        for code, trade_date, close in rows
    }


# ---------------------------------------------------------
# UPSERT FUNCTIONS
# ---------------------------------------------------------

def bulk_upsert_stock_candles(conn, rows):
    if not rows:
        return

    unique_rows = list({
        (r[0], r[1]): r
        for r in rows
    }.values())

    query = """
        INSERT INTO daily_candles
            (symbol, trade_date, open, high, low, close, volume)
        VALUES %s

        ON CONFLICT (symbol, trade_date)
        DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume;
    """

    with conn.cursor() as cur:
        execute_values(cur, query, unique_rows, page_size=5000)


def bulk_upsert_external_candles(conn, rows):
    if not rows:
        return

    unique_rows = list({
        (r[0], r[1]): r
        for r in rows
    }.values())

    query = """
        INSERT INTO external_daily_candles
            (
                instrument_code,
                trade_date,
                open,
                high,
                low,
                close,
                volume,
                data_source
            )
        VALUES %s

        ON CONFLICT (instrument_code, trade_date)
        DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume,
            data_source = EXCLUDED.data_source,
            updated_at = CURRENT_TIMESTAMP;
    """

    with conn.cursor() as cur:
        execute_values(cur, query, unique_rows, page_size=5000)


# ---------------------------------------------------------
# CORPORATE ACTION LOGGING
# ---------------------------------------------------------

def log_corporate_actions(conn, target, flagged):
    with conn.cursor() as cur:

        cur.execute(
            "DELETE FROM corporate_action_logs WHERE detected_date = %s",
            (target,)
        )

        if flagged:
            execute_values(
                cur,
                """
                INSERT INTO corporate_action_logs
                    (
                        symbol,
                        detected_date,
                        previous_trade_date,
                        db_prev_close,
                        bhavcopy_prev_close,
                        pct_difference,
                        reason
                    )
                VALUES %s
                """,
                [
                    (
                        sym,
                        target,
                        prev_date,
                        db_close,
                        bhav_prev,
                        pct,
                        CORP_ACTION_REASON,
                    )
                    for sym, prev_date, db_close, bhav_prev, pct in flagged
                ],
            )


# ---------------------------------------------------------
# RAW FILE ARCHIVING AND CHECKSUM
# ---------------------------------------------------------

def archive_raw_file(target, filename, content):
    """
    Saves original NSE response bytes and SHA256 checksum.
    """

    day_dir = RAW_DIR / target.strftime("%Y%m%d")
    day_dir.mkdir(parents=True, exist_ok=True)

    file_path = day_dir / filename
    checksum_path = day_dir / f"{filename}.sha256"

    file_path.write_bytes(content)

    checksum = hashlib.sha256(content).hexdigest()
    checksum_path.write_text(checksum, encoding="utf-8")

    logger.info(f"Raw NSE file archived: {file_path}")
    logger.info(f"SHA256: {checksum}")

    return file_path


# ---------------------------------------------------------
# NSE SESSION
# ---------------------------------------------------------

def create_nse_session():
    session = requests.Session()
    session.headers.update(NSE_HEADERS)

    try:
        session.get("https://www.nseindia.com", timeout=20)
    except requests.RequestException as exc:
        logger.warning(f"NSE homepage warm-up failed: {exc}")

    return session


# ---------------------------------------------------------
# BHAVCOPY HEADER NORMALIZATION
# ---------------------------------------------------------

def normalize_column_name(value):
    return re.sub(
        r"[^A-Z0-9]",
        "",
        str(value).strip().upper()
    )


def normalize_bhavcopy_columns(df):
    """
    Explicit aliases for known header variations.
    Unknown or missing mandatory columns cause a hard failure.
    """

    aliases = {
        "SYMBOL": ["SYMBOL", "TCKRSYMB"],
        "SERIES": ["SERIES", "SCTYSRS"],
        "PREV_CLOSE": ["PREV_CLOSE", "PREVCLOSE", "PREV_CLOS"],
        "OPEN_PRICE": ["OPEN_PRICE", "OPENPRICE", "OPNPRIC"],
        "HIGH_PRICE": ["HIGH_PRICE", "HIGHPRICE", "HGHPRIC"],
        "LOW_PRICE": ["LOW_PRICE", "LOWPRICE", "LWPRIC"],
        "CLOSE_PRICE": ["CLOSE_PRICE", "CLOSEPRICE", "CLSPRIC"],
        "TTL_TRD_QNTY": [
            "TTL_TRD_QNTY",
            "TTLTRDQNTY",
            "TOTTRDQTY",
            "TOTALTRADEDQUANTITY",
        ],
    }

    actual = {
        normalize_column_name(col): col
        for col in df.columns
    }

    rename = {}

    for standard_name, possible_names in aliases.items():

        found = None

        for alias in possible_names:
            key = normalize_column_name(alias)

            if key in actual:
                found = actual[key]
                break

        if found is None:
            raise BhavcopyInvalid(
                f"Required Bhavcopy column missing: {standard_name}. "
                f"Available columns: {list(df.columns)}"
            )

        rename[found] = standard_name

    return df.rename(columns=rename)


# ---------------------------------------------------------
# NSE BHAVCOPY DOWNLOAD
# ---------------------------------------------------------

def download_bhavcopy(target):
    """
    Downloads NSE Full Bhavcopy CSV.

    Returns:
        DataFrame indexed by SYMBOL

    Returns None for HTTP 404.
    """

    url = (
        "https://nsearchives.nseindia.com/products/content/"
        f"sec_bhavdata_full_{target:%d%m%Y}.csv"
    )

    session = create_nse_session()

    logger.info(f"Downloading NSE Bhavcopy: {url}")

    response = session.get(url, timeout=60)

    if response.status_code == 404:
        return None

    response.raise_for_status()

    content = response.content

    if not content:
        raise BhavcopyInvalid("NSE returned an empty file.")

    if content.lstrip().lower().startswith(
        (b"<html", b"<!doctype html")
    ):
        raise BhavcopyInvalid(
            "NSE returned an HTML page instead of a CSV file."
        )

    archive_raw_file(
        target,
        f"sec_bhavdata_full_{target:%d%m%Y}.csv",
        content,
    )

    try:
        df = pd.read_csv(io.BytesIO(content))
    except Exception as exc:
        raise BhavcopyInvalid(
            f"Could not parse NSE Bhavcopy CSV: {exc}"
        )

    if df.empty:
        raise BhavcopyInvalid("NSE Bhavcopy CSV is empty.")

    df.columns = df.columns.astype(str).str.strip()
    df = normalize_bhavcopy_columns(df)

    for col in ["SYMBOL", "SERIES"]:
        df[col] = df[col].astype(str).str.strip().str.upper()

    numeric_columns = [
        "PREV_CLOSE",
        "OPEN_PRICE",
        "HIGH_PRICE",
        "LOW_PRICE",
        "CLOSE_PRICE",
        "TTL_TRD_QNTY",
    ]

    for col in numeric_columns:
        df[col] = pd.to_numeric(
            df[col].astype(str).str.replace(",", "", regex=False).str.strip(),
            errors="coerce",
        )

    # Prefer EQ when a symbol has multiple series.
    df = df.sort_values(
        "SERIES",
        key=lambda s: s.ne("EQ"),
        kind="stable",
    )

    df = df.drop_duplicates(
        subset=["SYMBOL"],
        keep="first",
    )

    df = df.set_index("SYMBOL")

    return df


# ---------------------------------------------------------
# NSE INDEX DATA DOWNLOAD
# ---------------------------------------------------------

def normalize_index_columns(df):
    """
    Normalizes the NSE ind_close_all CSV.

    Expected logical fields:
        Index Name
        Open Index Value
        High Index Value
        Low Index Value
        Closing Index Value
        Volume
    """

    aliases = {
        "INDEX_NAME": [
            "Index Name",
            "INDEX_NAME",
            "Index",
        ],
        "OPEN": [
            "Open Index Value",
            "OPEN_INDEX_VALUE",
            "Open",
        ],
        "HIGH": [
            "High Index Value",
            "HIGH_INDEX_VALUE",
            "High",
        ],
        "LOW": [
            "Low Index Value",
            "LOW_INDEX_VALUE",
            "Low",
        ],
        "CLOSE": [
            "Closing Index Value",
            "CLOSING_INDEX_VALUE",
            "Close",
        ],
        "VOLUME": [
            "Volume",
            "Index Volume",
        ],
    }

    actual = {
        normalize_column_name(col): col
        for col in df.columns
    }

    rename = {}

    for standard, candidates in aliases.items():

        found = None

        for candidate in candidates:
            key = normalize_column_name(candidate)

            if key in actual:
                found = actual[key]
                break

        if found is not None:
            rename[found] = standard

        elif standard != "VOLUME":
            raise IndexDataInvalid(
                f"Required index CSV column missing: {standard}. "
                f"Available columns: {list(df.columns)}"
            )

    return df.rename(columns=rename)


def normalize_index_name(value):
    return re.sub(
        r"[^A-Z0-9]",
        "",
        str(value).upper()
    )


def download_index_data(target, indices):
    """
    Downloads NSE daily index close report.

    Index data is stored separately from stock and ETF candles.
    No corporate-action checks are applied to indices.
    """

    if not indices:
        return []

    url = (
        "https://nsearchives.nseindia.com/content/indices/"
        f"ind_close_all_{target:%d%m%Y}.csv"
    )

    session = create_nse_session()

    logger.info(f"Downloading NSE index data: {url}")

    response = session.get(url, timeout=60)

    if response.status_code == 404:
        logger.warning(
            "NSE index report is unavailable for this date."
        )
        return []

    response.raise_for_status()

    content = response.content

    if not content:
        raise IndexDataInvalid("NSE index report is empty.")

    if content.lstrip().lower().startswith(
        (b"<html", b"<!doctype html")
    ):
        raise IndexDataInvalid(
            "NSE returned HTML instead of index CSV."
        )

    archive_raw_file(
        target,
        f"ind_close_all_{target:%d%m%Y}.csv",
        content,
    )

    try:
        df = pd.read_csv(io.BytesIO(content))
    except Exception as exc:
        raise IndexDataInvalid(
            f"Could not parse index CSV: {exc}"
        )

    if df.empty:
        raise IndexDataInvalid("NSE index CSV has no rows.")

    df.columns = df.columns.astype(str).str.strip()
    df = normalize_index_columns(df)

    for col in ["OPEN", "HIGH", "LOW", "CLOSE", "VOLUME"]:
        if col in df.columns:
            df[col] = pd.to_numeric(
                df[col].astype(str).str.replace(",", "", regex=False),
                errors="coerce",
            )

    # Match the index report name to the database instrument_name.
    lookup = {}

    for code, details in indices.items():
        lookup[normalize_index_name(details["name"])] = code

    rows = []

    for _, r in df.iterrows():

        report_name = normalize_index_name(r["INDEX_NAME"])
        code = lookup.get(report_name)

        if code is None:
            continue

        o = r["OPEN"]
        h = r["HIGH"]
        l = r["LOW"]
        c = r["CLOSE"]
        v = r.get("VOLUME", 0)

        if any(pd.isna(x) for x in [o, h, l, c]):
            logger.warning(
                f"[{code}] Index row has missing OHLC values."
            )
            continue

        if min(o, h, l, c) <= 0:
            logger.warning(
                f"[{code}] Index row has non-positive prices."
            )
            continue

        if h < max(o, c) or l > min(o, c) or h < l:
            logger.warning(
                f"[{code}] Index row has inconsistent OHLC values."
            )
            continue

        volume = 0 if pd.isna(v) else int(v)

        rows.append((
            code,
            target,
            round(float(o), 2),
            round(float(h), 2),
            round(float(l), 2),
            round(float(c), 2),
            volume,
            "NSE",
        ))

    matched_codes = {r[0] for r in rows}
    missing_codes = set(indices) - matched_codes

    if missing_codes:
        logger.warning(
            f"Index rows missing from NSE report: {sorted(missing_codes)}"
        )

    return rows


# ---------------------------------------------------------
# RETRY LOGIC
# ---------------------------------------------------------

def get_bhavcopy(target, is_today):
    """
    For today's report:
        Retry until 10 PM IST.

    For a historical date:
        One attempt only.
    """

    deadline = datetime.combine(
        target,
        PUBLISH_DEADLINE,
        tzinfo=IST,
    )

    while True:

        try:
            bhav = download_bhavcopy(target)

            if bhav is not None:
                return bhav

            reason = "NSE Bhavcopy not published."

        except requests.RequestException as exc:

            if not is_today:
                raise

            reason = f"NSE download error: {exc}"

        except BhavcopyInvalid as exc:

            if not is_today:
                raise

            reason = f"NSE file validation error: {exc}"

            logger.warning(reason)

        if not is_today:
            return None

        now = datetime.now(IST)

        if now >= deadline:
            raise BhavcopyUnavailable(
                f"Bhavcopy unavailable or invalid at "
                f"{PUBLISH_DEADLINE:%H:%M} IST. Last issue: {reason}"
            )

        logger.info(
            f"{reason} Retrying in {POLL_INTERVAL // 60} minutes."
        )

        time.sleep(POLL_INTERVAL)


# ---------------------------------------------------------
# BHAVCOPY VALIDATION
# ---------------------------------------------------------

def check_bhavcopy_file(bhav, universe):
    if len(bhav) < MIN_BHAV_ROWS:
        raise BhavcopyInvalid(
            f"Bhavcopy has {len(bhav)} rows; "
            f"minimum required is {MIN_BHAV_ROWS}."
        )

    matched = [
        sym for sym in universe
        if sym in bhav.index
    ]

    coverage = len(matched) / max(len(universe), 1)

    if coverage < MIN_UNIVERSE_COVERAGE:
        raise BhavcopyInvalid(
            f"Universe coverage is {coverage:.1%}; "
            f"minimum required is {MIN_UNIVERSE_COVERAGE:.1%}. "
            f"Matched {len(matched)} of {len(universe)}."
        )

    return matched


# ---------------------------------------------------------
# CORPORATE ACTION DETECTION
# ---------------------------------------------------------

def detect_corporate_actions(
    bhav,
    prev_closes,
    target,
    issues,
    label="stock",
):
    """
    Compares:
        NSE PREV_CLOSE
        versus
        previous stored close

    This identifies possible corporate-action candidates.
    It does not prove that every difference is a corporate action.
    """

    flagged = []
    stale = []

    for sym, (prev_date, db_close) in prev_closes.items():

        if sym not in bhav.index:
            continue

        if db_close <= 0:
            continue

        if prev_date < target - timedelta(days=7):
            stale.append(sym)
            continue

        bhav_prev = bhav.at[sym, "PREV_CLOSE"]

        if pd.isna(bhav_prev) or float(bhav_prev) <= 0:
            continue

        pct = (
            (float(bhav_prev) - db_close)
            / db_close
        ) * 100

        if abs(pct) > CORP_ACTION_THRESHOLD_PCT:

            pct = max(min(pct, 9999.0), -9999.0)

            flagged.append((
                sym,
                prev_date,
                db_close,
                round(float(bhav_prev), 2),
                round(pct, 4),
            ))

    if stale:
        issues.append((
            None,
            "WARN",
            f"{len(stale)} {label} instruments skipped from "
            f"corporate-action comparison because their stored "
            f"data was older than 7 days."
        ))

    return flagged


# ---------------------------------------------------------
# CANDLE VALIDATION
# ---------------------------------------------------------

def candle_problems(row):
    """
    Row:
        symbol, date, open, high, low, close, volume
    """

    _, _, o, h, l, c, v = row

    problems = []

    for name, value in [
        ("open", o),
        ("high", h),
        ("low", l),
        ("close", c),
    ]:

        if value is None or pd.isna(value):
            problems.append(f"{name} missing")

        elif value <= 0:
            problems.append(f"{name} not positive")

    if not problems:

        if h < l:
            problems.append("high below low")

        if h < max(o, c):
            problems.append("high below open/close")

        if l > min(o, c):
            problems.append("low above open/close")

    if v is None or pd.isna(v):
        problems.append("volume missing")

    elif v < 0:
        problems.append("negative volume")

    return problems


def validate_candles(rows, issues):
    valid = []
    rejected = 0

    for row in rows:

        problems = candle_problems(row)

        if problems:
            rejected += 1

            issues.append((
                row[0],
                "REJECT",
                f"{row[1]}: " + "; ".join(problems),
            ))

        else:
            valid.append(row)

    return valid, rejected


def build_bhav_rows(bhav, target, instruments, skip):
    rows = []

    for code in instruments:

        if code not in bhav.index or code in skip:
            continue

        r = bhav.loc[code]

        o = r["OPEN_PRICE"]
        h = r["HIGH_PRICE"]
        l = r["LOW_PRICE"]
        c = r["CLOSE_PRICE"]
        v = r["TTL_TRD_QNTY"]

        rows.append((
            code,
            target,
            None if pd.isna(o) else round(float(o), 2),
            None if pd.isna(h) else round(float(h), 2),
            None if pd.isna(l) else round(float(l), 2),
            None if pd.isna(c) else round(float(c), 2),
            None if pd.isna(v) else int(v),
        ))

    return rows


def check_large_moves(rows, prev_closes, issues):
    for sym, _, _, _, _, close, _ in rows:

        if sym not in prev_closes:
            continue

        previous_close = prev_closes[sym][1]

        if previous_close <= 0:
            continue

        pct = (
            (close - previous_close)
            / previous_close
        ) * 100

        if abs(pct) > LARGE_MOVE_PCT:
            issues.append((
                sym,
                "WARN",
                f"One-day move {pct:+.2f}%. "
                f"Saved, but requires review."
            ))


# ---------------------------------------------------------
# ANGEL ONE
# ---------------------------------------------------------

_last_request_start = 0.0


def throttle():
    global _last_request_start

    wait = (
        MIN_REQUEST_INTERVAL
        - (time.monotonic() - _last_request_start)
    )

    if wait > 0:
        time.sleep(wait)

    _last_request_start = time.monotonic()


def is_rate_limit(message):
    return any(
        key in str(message).lower()
        for key in RATE_LIMIT_KEYWORDS
    )


def connect_angel():
    smart = SmartConnect(api_key=ANGEL_API_KEY)

    session = smart.generateSession(
        ANGEL_CLIENT_CODE,
        ANGEL_PIN,
        pyotp.TOTP(ANGEL_TOTP_SECRET).now(),
    )

    if not session or not session.get("status"):
        raise RuntimeError(
            f"Angel One login failed: {session}"
        )

    logger.info("Angel One authentication successful.")

    return smart


def fetch_history(
    smart,
    symbol,
    token,
    from_str,
    to_str,
):
    """
    Returns rows with Python date objects.

    This fixes the original bug where Angel One dates were strings
    but the target date was a Python date.
    """

    params = {
        "exchange": "NSE",
        "symboltoken": str(token),
        "interval": "ONE_DAY",
        "fromdate": from_str,
        "todate": to_str,
    }

    errors = 0
    rate_hits = 0

    while True:

        try:
            throttle()

            response = smart.getCandleData(params)

            if (
                response
                and response.get("status")
                and response.get("data")
            ):

                rows = []

                for candle in response["data"]:

                    candle_date = pd.to_datetime(
                        candle[0]
                    ).date()

                    rows.append((
                        symbol,
                        candle_date,
                        round(float(candle[1]), 2),
                        round(float(candle[2]), 2),
                        round(float(candle[3]), 2),
                        round(float(candle[4]), 2),
                        int(candle[5]),
                    ))

                return rows, None

            message = str(
                (response or {}).get("message")
                or "Empty response"
            )

            if is_rate_limit(message):
                kind = "rate"
                detail = message

            elif response and response.get("status"):
                return [], f"No candle data: {message}"

            else:
                kind = "error"
                detail = message

        except Exception as exc:

            if is_rate_limit(exc):
                kind = "rate"
                detail = str(exc)

            else:
                kind = "error"
                detail = f"{type(exc).__name__}: {exc}"

        if kind == "rate":

            rate_hits += 1

            if rate_hits > MAX_RATE_LIMIT_HITS:
                return [], f"Rate limited: {detail}"

            wait = RATE_LIMIT_BACKOFF[
                min(rate_hits - 1, len(RATE_LIMIT_BACKOFF) - 1)
            ]

            logger.warning(
                f"[{symbol}] Rate limited. Waiting {wait} seconds."
            )

            time.sleep(wait)

        else:

            errors += 1

            if errors >= MAX_ERROR_RETRIES:
                return [], (
                    f"Failed after {MAX_ERROR_RETRIES} attempts: "
                    f"{detail}"
                )

            time.sleep(errors * 2)


def refetch_histories(
    instruments,
    symbols,
    target,
    bhav_close,
    issues,
    destination="stock",
):
    """
    Downloads 550 calendar days of Angel One history.

    Safety:
      1. Validate returned candles.
      2. Confirm the target-date candle exists.
      3. Compare target close against NSE Bhavcopy close.
      4. Do not write any history if the target candle is missing
         or the close differs beyond PRICE_TOLERANCE_PCT.
      5. Historical overwrite is controlled by
         ALLOW_ANGEL_HISTORY_OVERWRITE.
    """

    from_str = (
        target - timedelta(days=HISTORY_DAYS)
    ).strftime("%Y-%m-%d 09:00")

    to_str = target.strftime("%Y-%m-%d 15:30")

    smart = connect_angel()

    failed = []

    try:

        for sym in sorted(symbols):

            details = instruments[sym]
            token = (
                details["angel_token"]
                if isinstance(details, dict)
                else details
            )

            if not token:
                reason = "Angel One token missing"

                failed.append((sym, reason))

                issues.append((
                    sym,
                    "ERROR",
                    reason,
                ))

                continue

            rows, reason = fetch_history(
                smart,
                sym,
                token,
                from_str,
                to_str,
            )

            if reason:
                failed.append((sym, reason))

                issues.append((
                    sym,
                    "ERROR",
                    f"Angel One re-fetch failed: {reason}",
                ))

                continue

            valid, rejected = validate_candles(
                rows,
                issues,
            )

            if rejected:
                logger.warning(
                    f"[{sym}] {rejected} Angel One candles rejected."
                )

            target_rows = [
                row for row in valid
                if row[1] == target
            ]

            if not target_rows:

                reason = (
                    f"Angel One history has no target-date "
                    f"candle for {target}"
                )

                failed.append((sym, reason))

                issues.append((
                    sym,
                    "ERROR",
                    reason,
                ))

                continue

            target_close = target_rows[0][5]
            nse_close = bhav_close.get(sym)

            if (
                nse_close is None
                or pd.isna(nse_close)
                or float(nse_close) <= 0
            ):

                reason = "NSE target close unavailable for comparison"

                failed.append((sym, reason))

                issues.append((
                    sym,
                    "ERROR",
                    reason,
                ))

                continue

            difference = (
                abs(target_close - float(nse_close))
                / float(nse_close)
            ) * 100

            if difference > PRICE_TOLERANCE_PCT:

                reason = (
                    f"Angel One close {target_close} differs from "
                    f"NSE close {nse_close} by {difference:.2f}%"
                )

                failed.append((sym, reason))

                issues.append((
                    sym,
                    "ERROR",
                    reason + ". Historical overwrite blocked.",
                ))

                logger.error(f"[{sym}] {reason}")

                continue

            if not ALLOW_ANGEL_HISTORY_OVERWRITE:

                logger.warning(
                    f"[{sym}] Target close matched NSE. "
                    f"Validated {len(valid)} Angel One candles, "
                    f"but historical overwrite is disabled."
                )

                issues.append((
                    sym,
                    "WARN",
                    "Angel One history validated and target close "
                    "matched NSE, but historical overwrite is "
                    "disabled by configuration.",
                ))

                continue

            if destination == "stock":

                with db() as conn:
                    bulk_upsert_stock_candles(conn, valid)

            else:

                external_rows = [
                    (
                        row[0],
                        row[1],
                        row[2],
                        row[3],
                        row[4],
                        row[5],
                        row[6],
                        "ANGEL_ONE",
                    )
                    for row in valid
                ]

                with db() as conn:
                    bulk_upsert_external_candles(
                        conn,
                        external_rows,
                    )

            logger.info(
                f"[{sym}] Saved {len(valid)} Angel One candles."
            )

    finally:

        try:
            smart.terminateSession(ANGEL_CLIENT_CODE)
        except Exception:
            logger.warning(
                "Could not terminate Angel One session cleanly."
            )

    return failed


# ---------------------------------------------------------
# ETF PROCESSING
# ---------------------------------------------------------

def process_etfs(
    bhav,
    target,
    etfs,
    prev_external,
    issues,
):
    if not etfs:
        logger.info("No ETFs configured in external_market_instruments.")
        return 0, 0, []

    etf_codes = set(etfs)

    available = [
        code for code in etf_codes
        if code in bhav.index
    ]

    missing = sorted(etf_codes - set(available))

    for code in missing:
        issues.append((
            code,
            "WARN",
            "ETF not found in NSE equity Bhavcopy.",
        ))

    etf_bhav = bhav.loc[available].copy()

    flagged = detect_corporate_actions(
        etf_bhav,
        prev_external,
        target,
        issues,
        label="ETF",
    )

    affected = {row[0] for row in flagged}

    if flagged:
        with db() as conn:
            log_corporate_actions(conn, target, flagged)

    rows = build_bhav_rows(
        etf_bhav,
        target,
        etf_codes,
        skip=affected,
    )

    valid, rejected = validate_candles(rows, issues)

    check_large_moves(valid, prev_external, issues)

    external_rows = [
        (
            row[0],
            row[1],
            row[2],
            row[3],
            row[4],
            row[5],
            row[6],
            "NSE_BHAVCOPY",
        )
        for row in valid
    ]

    with db() as conn:
        bulk_upsert_external_candles(
            conn,
            external_rows,
        )

    # Angel One fallback for ETF corporate-action candidates.
    failed = []

    if affected:

        bhav_close = etf_bhav["CLOSE_PRICE"].to_dict()

        failed = refetch_histories(
            etfs,
            affected,
            target,
            bhav_close,
            issues,
            destination="external",
        )

    logger.info(
        f"ETF processing: {len(valid)} saved, "
        f"{rejected} rejected, "
        f"{len(affected)} corporate-action candidates."
    )

    return len(valid), rejected, failed


# ---------------------------------------------------------
# INDEX PROCESSING
# ---------------------------------------------------------

def process_indices(target, indices, issues):
    if not indices:
        logger.info("No indices configured.")
        return 0

    try:
        rows = download_index_data(target, indices)

    except IndexDataInvalid as exc:

        issues.append((
            None,
            "ERROR",
            f"Index report validation failed: {exc}",
        ))

        logger.error(str(exc))

        return 0

    if not rows:
        issues.append((
            None,
            "WARN",
            "No index candles were downloaded from NSE.",
        ))

        return 0

    with db() as conn:
        bulk_upsert_external_candles(conn, rows)

    logger.info(
        f"Index candles saved: {len(rows)}"
    )

    return len(rows)


# ---------------------------------------------------------
# EMA 200
# ---------------------------------------------------------

def ema_check(target, issues):
    start = target - timedelta(days=HISTORY_DAYS)

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT
                    symbol,
                    trade_date,
                    close
                FROM daily_candles
                WHERE trade_date >= %s
                  AND trade_date <= %s
                ORDER BY symbol, trade_date
            """, (start, target))

            rows = cur.fetchall()

    df = pd.DataFrame(
        rows,
        columns=["symbol", "trade_date", "close"],
    )

    if df.empty:
        issues.append((
            None,
            "WARN",
            "No stock candles available for EMA200 calculation.",
        ))

        return pd.DataFrame(), [], None

    df["close"] = pd.to_numeric(
        df["close"],
        errors="coerce",
    )

    results = []
    insufficient = []

    for sym, group in df.groupby("symbol"):

        group = group.sort_values("trade_date")

        closes = group["close"].reset_index(drop=True)

        if len(closes) < EMA_SPAN:
            insufficient.append(sym)
            continue

        ema = closes.ewm(
            span=EMA_SPAN,
            adjust=False,
        ).mean()

        last_close = closes.iloc[-1]
        last_ema = ema.iloc[-1]

        previous_above = closes.iloc[-2] > ema.iloc[-2]
        currently_above = last_close > last_ema

        last_date = group["trade_date"].iloc[-1]
        is_current = last_date == target

        results.append({
            "symbol": sym,
            "last_date": last_date,
            "close": round(float(last_close), 2),
            "ema200": round(float(last_ema), 2),
            "above_ema200": bool(currently_above),
            "crossed_above_today": bool(
                currently_above and not previous_above
            ),
            "crossed_below_today": bool(
                not currently_above and previous_above
            ),
            "is_current": bool(is_current),
        })

        if not is_current:
            issues.append((
                sym,
                "WARN",
                f"No candle for {target}; EMA200 uses older data.",
            ))

    if insufficient:
        issues.append((
            None,
            "WARN",
            f"{len(insufficient)} symbols have fewer than "
            f"{EMA_SPAN} candles.",
        ))

    result = pd.DataFrame(results)

    output_path = (
        OUTPUT_DIR / f"ema200_{target:%Y%m%d}.csv"
    )

    if not result.empty:
        result.sort_values("symbol").to_csv(
            output_path,
            index=False,
        )

    return result, insufficient, output_path


# ---------------------------------------------------------
# MAIN RUN
# ---------------------------------------------------------

def run(target, today):

    issues = []

    stock_saved = 0
    stock_rejected = 0
    stock_affected = set()
    stock_refetch_failed = []

    etf_saved = 0
    etf_rejected = 0
    etf_refetch_failed = []

    index_saved = 0

    result = pd.DataFrame()
    ema_output = None

    try:

        if target > today:
            raise ValueError(
                f"Target date {target} is in the future."
            )

        if target.weekday() >= 5:
            logger.info(
                f"{target} is a weekend. Nothing to do."
            )
            return 0

        if target in NSE_HOLIDAYS:
            logger.info(
                f"{target} is an NSE holiday. Nothing to do."
            )
            return 0

        logger.info("=" * 70)
        logger.info(f"Starting EOD update for {target}")
        logger.info("=" * 70)

        # Load all database configuration before processing.
        with db() as conn:

            init_quality_table(conn)

            universe = load_universe(conn)

            etfs, indices = load_external_instruments(conn)

            prev_stock = load_prev_stock_closes(
                conn,
                target,
            )

            prev_external = load_prev_external_closes(
                conn,
                target,
            )

        if not universe:
            raise RuntimeError(
                "No stock instruments found in instruments table."
            )

        logger.info(
            f"Stock universe: {len(universe)}"
        )

        logger.info(
            f"ETF universe: {len(etfs)}"
        )

        logger.info(
            f"Index universe: {len(indices)}"
        )

        # -------------------------------------------------
        # 1. NSE EQUITY BHAVCOPY
        # -------------------------------------------------

        bhav = get_bhavcopy(
            target,
            is_today=(target == today),
        )

        if bhav is None:
            logger.info(
                "No Bhavcopy for this historical date. "
                "No market-data update performed."
            )
            return 0

        # -------------------------------------------------
        # 2. STRICT STOCK UNIVERSE COVERAGE
        # -------------------------------------------------

        matched = check_bhavcopy_file(
            bhav,
            universe,
        )

        logger.info(
            f"Stock universe coverage: "
            f"{len(matched)}/{len(universe)}"
        )

        missing = sorted(
            set(universe) - set(matched)
        )

        for sym in missing:
            issues.append((
                sym,
                "WARN",
                "Stock not found in NSE Bhavcopy.",
            ))

        # -------------------------------------------------
        # 3. STOCK CORPORATE ACTION DETECTION
        # -------------------------------------------------

        stock_bhav = bhav[
            bhav.index.isin(universe)
        ]

        flagged = detect_corporate_actions(
            stock_bhav,
            prev_stock,
            target,
            issues,
            label="stock",
        )

        stock_affected = {
            row[0] for row in flagged
        }

        logger.info(
            f"Stock corporate-action candidates: "
            f"{len(stock_affected)} "
            f"{sorted(stock_affected)}"
        )

        with db() as conn:
            log_corporate_actions(
                conn,
                target,
                flagged,
            )

        # -------------------------------------------------
        # 4. VALIDATE AND SAVE STOCK CANDLES
        # -------------------------------------------------

        stock_rows = build_bhav_rows(
            stock_bhav,
            target,
            universe,
            skip=stock_affected,
        )

        valid_stock, stock_rejected = validate_candles(
            stock_rows,
            issues,
        )

        check_large_moves(
            valid_stock,
            prev_stock,
            issues,
        )

        with db() as conn:
            bulk_upsert_stock_candles(
                conn,
                valid_stock,
            )

        stock_saved = len(valid_stock)

        logger.info(
            f"Stock candles saved: {stock_saved}; "
            f"rejected: {stock_rejected}"
        )

        # -------------------------------------------------
        # 5. ANGEL ONE STOCK FALLBACK
        # -------------------------------------------------

        if stock_affected:

            stock_bhav_close = (
                stock_bhav["CLOSE_PRICE"].to_dict()
            )

            stock_refetch_failed = refetch_histories(
                universe,
                stock_affected,
                target,
                stock_bhav_close,
                issues,
                destination="stock",
            )

        # -------------------------------------------------
        # 6. ETF PROCESSING
        # -------------------------------------------------

        etf_saved, etf_rejected, etf_refetch_failed = (
            process_etfs(
                bhav,
                target,
                etfs,
                prev_external,
                issues,
            )
        )

        # -------------------------------------------------
        # 7. INDEX PROCESSING
        # -------------------------------------------------

        index_saved = process_indices(
            target,
            indices,
            issues,
        )

        # -------------------------------------------------
        # 8. EMA 200
        # -------------------------------------------------

        result, insufficient, ema_output = ema_check(
            target,
            issues,
        )

        # -------------------------------------------------
        # 9. SUMMARY
        # -------------------------------------------------

        logger.info("=" * 70)
        logger.info(f"EOD SUMMARY: {target}")
        logger.info("-" * 70)

        logger.info(
            f"Stocks saved from NSE       : {stock_saved}"
        )

        logger.info(
            f"Stocks rejected             : {stock_rejected}"
        )

        logger.info(
            f"Stock corporate-action flags: {len(stock_affected)}"
        )

        logger.info(
            f"Stock Angel One failures    : {len(stock_refetch_failed)}"
        )

        logger.info(
            f"ETFs saved                  : {etf_saved}"
        )

        logger.info(
            f"ETFs rejected               : {etf_rejected}"
        )

        logger.info(
            f"ETF Angel One failures      : {len(etf_refetch_failed)}"
        )

        logger.info(
            f"Index candles saved         : {index_saved}"
        )

        if not result.empty:

            current = result[result["is_current"]]

            logger.info(
                f"EMA200 calculated           : {len(result)}"
            )

            logger.info(
                f"EMA200 using target close   : {len(current)}"
            )

            logger.info(
                f"Above EMA200                : "
                f"{int(result['above_ema200'].sum())}"
            )

            logger.info(
                f"Below EMA200                : "
                f"{int((~result['above_ema200']).sum())}"
            )

            ups = result[
                result["crossed_above_today"]
            ]["symbol"].tolist()

            downs = result[
                result["crossed_below_today"]
            ]["symbol"].tolist()

            logger.info(
                f"Crossed above EMA200        : {ups}"
            )

            logger.info(
                f"Crossed below EMA200        : {downs}"
            )

        logger.info(
            f"EMA file                    : {ema_output}"
        )

        logger.info(
            f"Quality issues              : {len(issues)}"
        )

        logger.info("=" * 70)

        return 0

    except BhavcopyUnavailable as exc:

        logger.error(f"FAILED: {exc}")

        issues.append((
            None,
            "ERROR",
            str(exc),
        ))

        return 1

    except BhavcopyInvalid as exc:

        logger.error(
            f"Bhavcopy rejected. No stock/ETF Bhavcopy candles "
            f"were written: {exc}"
        )

        issues.append((
            None,
            "ERROR",
            f"Bhavcopy rejected: {exc}",
        ))

        return 1

    except Exception:

        logger.exception(
            "EOD update failed unexpectedly."
        )

        issues.append((
            None,
            "ERROR",
            "Unexpected error. See daily_eod_update.log.",
        ))

        return 1

    finally:

        if issues:

            try:
                with db() as conn:

                    init_quality_table(conn)

                    write_quality_log(
                        conn,
                        target,
                        issues,
                    )

            except Exception as exc:

                logger.error(
                    f"Could not write data_quality_log: {exc}"
                )


# ---------------------------------------------------------
# ENTRY POINT
# ---------------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Daily NSE EOD market-data updater"
    )

    parser.add_argument(
        "--date",
        help="Target date in YYYY-MM-DD format. Defaults to today IST.",
    )

    args = parser.parse_args()

    today = datetime.now(IST).date()

    target = (
        date.fromisoformat(args.date)
        if args.date
        else today
    )

    logger.info(
        f"Current IST time: {datetime.now(IST):%Y-%m-%d %H:%M:%S}"
    )

    logger.info(
        f"Target trading date: {target}"
    )

    return run(target, today)


if __name__ == "__main__":
    sys.exit(main())
