"""
live_trader.py - momentum + trend-filter strategy on Dhan (NSE cash equity, CNC), deployed on Dhan Cloud.
Risk-off periods park the money in the gold ETF (MIRAEGOLD) instead of cash.

Commands
  python live_trader.py plan      evening, after the EOD update (~20:30 IST).
                                  Uses the day's close and decides what to do on the NEXT trading day.
                                  Saves the plan to live_plan. Places NO orders.
  python live_trader.py execute   morning (~09:20 IST). Sells first (stocks and gold), waits for fills,
                                  then buys: stocks when the filter is ON, gold when it is OFF.
  python live_trader.py status    shows what the database thinks we hold, and the pending plan.

Regime rule
  Trend filter ON   -> sell MIRAEGOLD if held, then run the stock momentum portfolio.
  Trend filter OFF  -> sell every stock, then put (almost) all cash into MIRAEGOLD.
  While OFF, every evening plan re-issues the gold buy, so unspent cash is picked up the next day.

Mode
  LIVE_TRADING=1   real orders are sent to Dhan
  otherwise        DRY RUN: the plan is saved, orders are only printed. Dhan is read-only (holdings, funds).

Safety
  - Nothing is sent before START_DATE.
  - Refuses to run if our database holdings differ from Dhan's holdings.
  - Orders are LIMIT orders at reference close +/- ORDER_BAND, never blind market orders.
  - Unfilled stock buys are kept as DEFERRED and retried for a few days; dropped when a new plan supersedes them.
  - Fails closed: missing holiday list, missing gold price, or missing gold instrument stops the run.
  - Every live order is written to live_orders. Every full position is written to portfolio_trades.

Dhan Cloud notes
  - Dhan's Cloud FAQ says Cloud deployments do not need a static IP, so no VPS is required.
  - Files this script reads (scrip master, index CSVs, holiday CSV) must be included in the deployment package.
  - Database access from Dhan Cloud to NEON_DB_URL must be confirmed before going live.
"""

import os
import sys
import math
import time
import logging
import argparse
from contextlib import contextmanager
from datetime import datetime, date, timedelta, timezone

import numpy as np
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from dhanhq import DhanContext, dhanhq

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                    handlers=[logging.StreamHandler()])
log = logging.getLogger("live")
IST = timezone(timedelta(hours=5, minutes=30))


# ---------------------------------------------------------------- configuration
def req(name):
    value = os.getenv(name)
    if not value:
        sys.exit(f"Missing environment variable {name} (set it in the Dhan Cloud deployment environment).")
    return value


def load_holidays(path):
    """NSE trading holidays. Empty or missing list would make next_trading_day() wrong, so this fails closed."""
    if not os.path.exists(path):
        sys.exit(f"{path} not found. Provide the NSE holiday list (one column 'date', YYYY-MM-DD).")
    df = pd.read_csv(path)
    if df.empty:
        sys.exit(f"{path} is empty.")
    return set(pd.to_datetime(df.iloc[:, 0], errors="raise").dt.date)


NEON_DB_URL = "postgresql://neondb_owner:npg_RFMQB8jr1lIS@ep-plain-sunset-biron83z-pooler.c-5.ap-southeast-1.aws.neon.tech/neondb?sslmode=require&channel_binding=require"
DHAN_CLIENT_ID = "1113516006"
DHAN_ACCESS_TOKEN = "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzUxMiJ9.eyJ1c2VyUmVnaW9uIjoiUjEiLCJpc3MiOiJkaGFuIiwicGFydG5lcklkIjoiIiwiZXhwIjoxNzk2MDQ1MDQ0LCJpYXQiOjE3OTU5NTg2NDQsInRva2VuQ29uc3VtZXJUeXBlIjoiU0VMRiIsIndlYmhvb2tVcmwiOiIiLCJkaGFuQ2xpZW50SWQiOiIxMTEzNTE2MDA2In0.yu5w1Kj3CzfsGxxxu1hZy-gU-vVB2YVQQRFJmCo4yDTOuliGVgbaFspnJ6zVrGf1zFwetNdgM4wXJcmdHcs5QA"
LIVE = os.getenv("LIVE_TRADING", "0") == "1"

START_DATE = date(2026, 12, 1)
SCRIP_MASTER_CSV = "api-scrip-master.csv"         # Dhan scrip master file, uploaded with the deployment
NIFTY500_INDEX_CSV = "Nifty 500.csv"              # date, posttax_equity   (must end on the plan date)
MOM50_INDEX_CSV = "Nifty 500 Momentum 50.csv"     # date, close            (must end on the plan date)
NSE_HOLIDAY_CSV = "nse_holidays.csv"              # date column, keep in sync with daily_eod_update.py
NSE_HOLIDAYS = load_holidays(NSE_HOLIDAY_CSV)

# strategy settings (the values in your backtest SETTINGS block)
N_POS = 20
MAX_W = 0.35
CAP_NEW = 0.06
RANK_EXIT = 30
SMA_LEN = 200
STOP_DD = 0.10
SKIP = 1                                          # NOTE: 1 trading day. A "skip 1 month" would be 21. Confirm vs backtest.
VOL_WIN = 126
MOM_WEIGHTS = {126: 0.5, 252: 0.5}                # r6 and r12 in trading days (21 per month)
REG_N_SMA = 200                                   # NIFTY 500 vs its SMA200  (entry condition, with M50)
REG_M_EMA = 100                                   # Momentum 50 vs its EMA100 (exit condition)
REG_BUF = 0.02
REG_CONF = 3

# gold parking (risk-off)
GOLD_SYMBOL = "MIRAEGOLD"                         # Mirae Asset Gold ETF, NSE symbol. Verify in the scrip master.
GOLD_CASH_RESERVE = 0.005                         # keep 0.5% of cash for charges and rounding

# order settings
ORDER_BAND = 0.005                                # limit = reference close +/- 0.5%
TICK = 0.05
FILL_WAIT_SECONDS = 300                           # wait up to 5 min for fills, then cancel the rest
DEFERRED_MAX_AGE_DAYS = 4                         # unfilled stock buys are retried for this many calendar days
EXCH = "NSE_EQ"
PRODUCT = "CNC"
TERMINAL = {"TRADED", "REJECTED", "CANCELLED", "EXPIRED"}


# ---------------------------------------------------------------- database
DDL = """
CREATE TABLE IF NOT EXISTS live_plan (
    id SERIAL PRIMARY KEY,
    plan_date DATE NOT NULL,
    exec_date DATE NOT NULL,
    seq INT NOT NULL,
    symbol VARCHAR(30) NOT NULL,
    action VARCHAR(12) NOT NULL,              -- SELL, TRIM, BUY_CAND, BUY_GOLD
    frac NUMERIC(10, 6),
    reason TEXT,
    ref_price NUMERIC(12, 2),
    status VARCHAR(12) NOT NULL DEFAULT 'PENDING',   -- PENDING, DONE, PARTIAL, DEFERRED, FAILED, SUPERSEDED
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_live_plan_exec ON live_plan (exec_date, status);

CREATE TABLE IF NOT EXISTS live_positions (
    symbol VARCHAR(30) PRIMARY KEY,
    quantity INT NOT NULL,
    peak_price NUMERIC(12, 2),
    trade_id INT,
    entry_date DATE,
    bought_qty INT NOT NULL DEFAULT 0,
    bought_value NUMERIC(14, 2) NOT NULL DEFAULT 0,
    sold_qty INT NOT NULL DEFAULT 0,
    sold_value NUMERIC(14, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS live_orders (
    id SERIAL PRIMARY KEY,
    exec_date DATE NOT NULL,
    plan_id INT,
    symbol VARCHAR(30) NOT NULL,
    side VARCHAR(4) NOT NULL,
    quantity INT NOT NULL,
    limit_price NUMERIC(12, 2),
    reason TEXT,
    dhan_order_id VARCHAR(40),
    status VARCHAR(20),
    filled_qty INT DEFAULT 0,
    avg_price NUMERIC(12, 2),
    message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""


@contextmanager
def db():
    conn = psycopg2.connect(NEON_DB_URL, keepalives=1, keepalives_idle=30,
                            keepalives_interval=10, keepalives_count=5)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_tables(conn):
    """Creates our tables. portfolio_trades must already exist (it is your entry table)."""
    with conn.cursor() as cur:
        cur.execute(DDL)


def load_universe(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT symbol FROM instruments")
        universe = {r[0] for r in cur.fetchall()}
    # the gold ETF is never a stock candidate, even if it is in the instruments table
    return universe - {GOLD_SYMBOL}


def load_positions(conn):
    with conn.cursor() as cur:
        cur.execute("""SELECT symbol, quantity, peak_price, trade_id, bought_value, bought_qty,
                              sold_qty, sold_value, entry_date FROM live_positions""")
        out = {}
        for r in cur.fetchall():
            out[r[0]] = dict(quantity=int(r[1]), peak=float(r[2]) if r[2] is not None else None,
                             trade_id=r[3], bought_value=float(r[4]), bought_qty=int(r[5]),
                             sold_qty=int(r[6]), sold_value=float(r[7]), entry_date=r[8])
        return out


def load_closes(conn, plan_date):
    with conn.cursor() as cur:
        cur.execute("""SELECT symbol, trade_date, close, volume FROM daily_candles
                       WHERE trade_date <= %s AND trade_date > %s""",
                    (plan_date, plan_date - timedelta(days=500)))
        rows = cur.fetchall()
    if not rows:
        sys.exit("No candles in daily_candles for the plan window. Run daily_eod_update.py first.")
    df = pd.DataFrame(rows, columns=["symbol", "trade_date", "close", "volume"])
    df["close"] = df["close"].astype(float)
    df["volume"] = df["volume"].astype(float)
    close = df.pivot(index="trade_date", columns="symbol", values="close").sort_index()
    vol = df.pivot(index="trade_date", columns="symbol", values="volume").sort_index()
    return close, vol


# ---------------------------------------------------------------- calendar
def next_trading_day(d):
    n = d + timedelta(days=1)
    while n.weekday() >= 5 or n in NSE_HOLIDAYS:
        n += timedelta(days=1)
    return n


def tick(x):
    return round(round(x / TICK) * TICK, 2)


# ---------------------------------------------------------------- strategy
def load_index(path, plan_date):
    df = pd.read_csv(path)
    df.columns = [c.strip().lower() for c in df.columns]
    dcol = "date" if "date" in df.columns else df.columns[0]
    vcol = next((c for c in ("posttax_equity", "close", "adj_close", "value") if c in df.columns), df.columns[1])
    s = pd.Series(pd.to_numeric(df[vcol], errors="coerce").values,
                  index=pd.to_datetime(df[dcol], errors="coerce"))
    s = s[s.index.notna() & s.notna() & (s > 0)].sort_index()
    s = s[~s.index.duplicated(keep="last")]
    if s.index[-1].date() != plan_date:
        sys.exit(f"{path} ends on {s.index[-1].date()}, expected {plan_date}. Update the index file first.")
    return s


def regime_series(n500, m50):
    """Same state machine as the backtest: ON = N500 > SMA200*(1+b) AND M50 > EMA100*(1+b);
    OFF = M50 <= EMA100*(1-b). Switch only after REG_CONF closes in a row."""
    union = n500.index.union(m50.index)
    n_ma = n500.rolling(REG_N_SMA, min_periods=REG_N_SMA).mean()
    m_ma = m50.ewm(span=REG_M_EMA, adjust=False, min_periods=REG_M_EMA).mean()

    def align(x):
        return x.reindex(union, method="ffill").fillna(False).astype(bool)

    n_on = align(n500 > n_ma * (1 + REG_BUF))
    m_on = align(m50 > m_ma * (1 + REG_BUF))
    m_off = align(m50 <= m_ma * (1 - REG_BUF))
    ok = align(n_ma.notna()) & align(m_ma.notna())
    enter = (n_on & m_on).values
    leave = m_off.values

    state, up, dn, out = False, 0, 0, []
    for e, l, o in zip(enter, leave, ok.values):
        if not o:
            state, up, dn = False, 0, 0
        else:
            up = up + 1 if e else 0
            dn = dn + 1 if l else 0
            if not state and up >= REG_CONF:
                state = True
            elif state and dn >= REG_CONF:
                state = False
        out.append(state)
    return pd.Series(out, index=union)


def rank_pool(close, vol, universe, last):
    """Momentum score (6m and 12m, skip SKIP days, divided by 126-day volatility), filtered by SMA200 and
    traded volume. Returns the ordered pool plus today's close and SMA200 per symbol."""
    cff = close.ffill(limit=5)
    raw = None
    for L, w in MOM_WEIGHTS.items():
        part = w * (cff.shift(SKIP) / cff.shift(SKIP + L) - 1)
        raw = part if raw is None else raw + part
    daily = cff.pct_change(fill_method=None)
    vol_ann = daily.rolling(VOL_WIN, min_periods=int(VOL_WIN * 0.8)).std() * np.sqrt(252)
    vol_ann = vol_ann.where(vol_ann > 1e-8)
    score = (raw / vol_ann).replace([np.inf, -np.inf], np.nan)
    sma = cff.rolling(SMA_LEN, min_periods=SMA_LEN).mean()

    s_last, px, m_last = score.loc[last], cff.loc[last], sma.loc[last]
    raw_close = close.loc[last]
    tv = vol.loc[last].fillna(0)
    pool = [s for s in s_last.index
            if s in universe
            and pd.notna(raw_close.get(s)) and tv.get(s, 0) > 0
            and pd.notna(s_last[s]) and pd.notna(px[s]) and pd.notna(m_last[s])
            and px[s] > m_last[s]]
    pool.sort(key=lambda s: -s_last[s])
    return pool, px, m_last


# ---------------------------------------------------------------- plan (evening)
def cmd_plan(plan_date):
    exec_date = next_trading_day(plan_date)
    log.info(f"PLAN for trading day {exec_date} (using the close of {plan_date})")

    with db() as conn:
        init_tables(conn)
        universe = load_universe(conn)
        held = load_positions(conn)
        close, vol = load_closes(conn, plan_date)

        if plan_date not in close.index:
            sys.exit(f"No candles for {plan_date}. Not a trading day, or the EOD update failed.")
        coverage = close.loc[plan_date].notna().sum() / max(len(universe), 1)
        if coverage < 0.9:
            sys.exit(f"Only {coverage:.0%} of the universe has a close on {plan_date}. Aborting.")
        if GOLD_SYMBOL not in close.columns or pd.isna(close.at[plan_date, GOLD_SYMBOL]):
            sys.exit(f"No {GOLD_SYMBOL} close on {plan_date} in daily_candles. Add it to the EOD update first.")

        n500 = load_index(NIFTY500_INDEX_CSV, plan_date)
        mom50 = load_index(MOM50_INDEX_CSV, plan_date)
        st = regime_series(n500, mom50)
        on_now, on_prev = bool(st.iloc[-1]), bool(st.iloc[-2])
        log.info(f"Trend filter: today {'ON (stocks)' if on_now else 'OFF (gold)'}, "
                 f"yesterday {'ON' if on_prev else 'OFF'}")

        pool, px, sma = rank_pool(close, vol, universe, plan_date)
        rank = {s: i + 1 for i, s in enumerate(pool)}

        # stock positions only; the gold ETF is handled separately
        held_eq = {s: h for s, h in held.items() if s != GOLD_SYMBOL}
        gold_qty = held[GOLD_SYMBOL]["quantity"] if GOLD_SYMBOL in held else 0

        peaks = {}
        for s, h in held_eq.items():
            p = px.get(s)
            if p is not None and pd.notna(p):
                peaks[s] = max(h["peak"] or 0.0, float(p))

        plan, sold = [], set()

        def add(sym, action, frac, reason):
            plan.append((sym, action, frac, reason))

        if not on_now:
            # risk-off: all stocks out, then all cash into gold
            for s in held_eq:
                add(s, "SELL", 1.0, "regime_off")
                sold.add(s)
            add(GOLD_SYMBOL, "BUY_GOLD", None, "regime_off_park_in_gold")
        else:
            # risk-on: gold out first, then the stock portfolio
            if gold_qty > 0:
                add(GOLD_SYMBOL, "SELL", 1.0, "regime_on_exit_gold")

            # emergency stop: drawdown from peak AND below SMA200 (both conditions, as in the backtest)
            for s in held_eq:
                p, m = px.get(s), sma.get(s)
                if p is None or pd.isna(p) or m is None or pd.isna(m):
                    continue
                if p < (1 - STOP_DD) * peaks.get(s, p) and p < m:
                    add(s, "SELL", 1.0, "emergency_stop")
                    sold.add(s)

            # monthly rebalance on the last trading day of the month, or the day the filter turns ON
            rebal = (exec_date.month != plan_date.month) or (not on_prev)
            if rebal:
                for s in held_eq:
                    if s in sold:
                        continue
                    p, m = px.get(s), sma.get(s)
                    if s in rank:
                        if rank[s] > RANK_EXIT:
                            add(s, "SELL", 1.0, "rank_exit")
                            sold.add(s)
                    elif p is not None and pd.notna(p) and m is not None and pd.notna(m) and p < m:
                        add(s, "SELL", 1.0, "trend_breakdown_sma")
                        sold.add(s)

                # trims: weight above MAX_W (weights use stock holdings value; cash is assumed fully invested)
                value = {s: held_eq[s]["quantity"] * float(px[s]) for s in held_eq
                         if s in px.index and pd.notna(px[s])}
                total = sum(value.values())
                for s, v in value.items():
                    if s in sold or total <= 0:
                        continue
                    w = v / total
                    if w > MAX_W:
                        add(s, "TRIM", 1 - MAX_W / w, "trim_max_w")

                kept = [s for s in held_eq if s not in sold]
                for s in [x for x in pool if x not in kept][:80]:
                    add(s, "BUY_CAND", None, f"rank {rank[s]}")

        rows = []
        for seq, (sym, action, frac, reason) in enumerate(plan, 1):
            ref = float(px[sym]) if sym in px.index and pd.notna(px[sym]) else None
            rows.append((plan_date, exec_date, seq, sym, action, frac, reason, ref))

        with conn.cursor() as cur:
            cur.execute("DELETE FROM live_plan WHERE exec_date = %s AND status = 'PENDING'", (exec_date,))
            if not on_now or any(r[4] == "BUY_CAND" for r in rows):
                cur.execute("UPDATE live_plan SET status = 'SUPERSEDED' "
                            "WHERE status = 'DEFERRED' AND action = 'BUY_CAND'")
            if rows:
                execute_values(cur, """INSERT INTO live_plan
                    (plan_date, exec_date, seq, symbol, action, frac, reason, ref_price) VALUES %s""", rows)
            for s, pk in peaks.items():
                cur.execute("UPDATE live_positions SET peak_price = %s WHERE symbol = %s", (pk, s))

    sells = [r for r in rows if r[4] in ("SELL", "TRIM")]
    buys = [r for r in rows if r[4] == "BUY_CAND"]
    gold = [r for r in rows if r[4] == "BUY_GOLD"]
    log.info(f"Plan saved for {exec_date}: {len(sells)} sell/trim orders, "
             f"{len(buys)} stock candidates (top {min(N_POS, len(buys))} will be used), "
             f"gold buy {'yes' if gold else 'no'}, holdings now {len(held_eq)} stocks + {gold_qty} gold.")
    for r in rows:
        log.info(f"  #{r[2]:<3} {r[4]:<9} {r[3]:<14} frac={r[5] if r[5] is None else round(r[5], 3)} "
                 f"ref={r[7]}  {r[6]}")
    pd.DataFrame(rows, columns=["plan_date", "exec_date", "seq", "symbol", "action", "frac",
                                "reason", "ref_price"]).to_csv(f"plan_{exec_date:%Y%m%d}.csv", index=False)
    return 0


# ---------------------------------------------------------------- Dhan helpers
def make_dhan():
    return dhanhq(DhanContext(DHAN_CLIENT_ID, DHAN_ACCESS_TOKEN))


def find_key(obj, *names):
    """Finds the first value stored under any of these key names, searching nested dicts and lists.
    Dhan's response layout can differ slightly between SDK versions, so this avoids hard-coding it."""
    if isinstance(obj, dict):
        for n in names:
            if obj.get(n) not in (None, ""):
                return obj[n]
        for v in obj.values():
            r = find_key(v, *names)
            if r not in (None, ""):
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = find_key(v, *names)
            if r not in (None, ""):
                return r
    return None


def find_key_like(obj, part):
    """Finds the first numeric value whose key contains `part` (case-insensitive)."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if part in str(k).lower() and isinstance(v, (int, float)):
                return float(v)
        for v in obj.values():
            r = find_key_like(v, part)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for v in obj:
            r = find_key_like(v, part)
            if r is not None:
                return r
    return None


def dhan_holdings(dhan):
    r = dhan.get_holdings()
    data = r.get("data", r) if isinstance(r, dict) else r
    if not isinstance(data, list):
        raise RuntimeError(f"Unexpected holdings response: {str(r)[:300]}")
    out = {}
    for h in data:
        if not isinstance(h, dict):
            continue
        sym = str(h.get("tradingSymbol", "")).strip()
        qty = int(float(h.get("totalQty") or 0))
        if sym and qty:
            out[sym] = qty
    return out


def dhan_cash(dhan):
    r = dhan.get_fund_limits()
    cash = find_key_like(r, "availab")
    if cash is None:
        raise RuntimeError(f"Could not read available balance from: {str(r)[:300]}")
    return cash


def load_sec_ids():
    df = pd.read_csv(SCRIP_MASTER_CSV, low_memory=False)
    need = ["SEM_EXM_EXCH_ID", "SEM_SEGMENT", "SEM_SERIES", "SEM_TRADING_SYMBOL", "SEM_SMST_SECURITY_ID"]
    missing = [c for c in need if c not in df.columns]
    if missing:
        sys.exit(f"Scrip master is missing columns {missing}. Check the file you uploaded.")
    df = df[(df["SEM_EXM_EXCH_ID"] == "NSE") & (df["SEM_SEGMENT"] == "E") & (df["SEM_SERIES"] == "EQ")]
    return dict(zip(df["SEM_TRADING_SYMBOL"].astype(str).str.strip(),
                    df["SEM_SMST_SECURITY_ID"].astype(str).str.strip()))


def order_info(dhan, order_id):
    r = dhan.get_order_by_id(order_id)
    status = str(find_key(r, "orderStatus") or "").upper()
    filled = int(float(find_key(r, "filledQty") or 0))
    avg = float(find_key(r, "averageTradedPrice") or 0)
    return status, filled, avg


def run_orders(dhan, orders):
    """Places LIMIT orders, waits for fills up to FILL_WAIT_SECONDS, cancels what is still open.
    In dry-run mode it only prints what it would place."""
    if not orders:
        return orders
    if not LIVE:
        for o in orders:
            log.info(f"DRY RUN  {o['side']:<4} {o['qty']:>6} {o['symbol']:<14} @ {o['price']:<10} ({o['reason']})")
            o["status"] = "DRY"
        return orders

    for o in orders:
        try:
            resp = dhan.place_order(security_id=o["sec_id"], exchange_segment=EXCH,
                                    transaction_type=o["side"], quantity=int(o["qty"]),
                                    order_type="LIMIT", product_type=PRODUCT, price=float(o["price"]),
                                    trigger_price=0, validity="DAY")
            oid = find_key(resp, "orderId", "order_id")
            if not oid:
                raise RuntimeError(f"no order id in response: {str(resp)[:300]}")
            o["order_id"], o["status"] = str(oid), "PLACED"
            log.info(f"PLACED   {o['side']:<4} {o['qty']:>6} {o['symbol']:<14} @ {o['price']} id={oid}")
        except Exception as e:
            o["status"], o["message"] = "ERROR", str(e)
            log.error(f"ERROR    {o['side']} {o['symbol']}: {e}")
        time.sleep(0.3)

    deadline = time.time() + FILL_WAIT_SECONDS
    while time.time() < deadline and any(o["status"] == "PLACED" for o in orders):
        for o in orders:
            if o["status"] == "PLACED":
                st, filled, avg = order_info(dhan, o["order_id"])
                o["filled"], o["avg"] = filled, avg
                if st in TERMINAL:
                    o["status"] = st
            time.sleep(0.3)
        time.sleep(5)

    for o in orders:
        if o["status"] == "PLACED":
            try:
                dhan.cancel_order(o["order_id"])
                log.warning(f"TIMEOUT  cancelled {o['side']} {o['symbol']} after {FILL_WAIT_SECONDS}s")
            except Exception as e:
                log.error(f"Could not cancel {o['symbol']} ({o['order_id']}): {e}")
            time.sleep(1)
            st, filled, avg = order_info(dhan, o["order_id"])
            o["status"], o["filled"], o["avg"] = (st or "CANCELLED"), filled, avg
        o.setdefault("filled", 0)
        o.setdefault("avg", 0.0)
    return orders


# ---------------------------------------------------------------- recording results
def apply_fill(cur, o, exec_date, ref):
    sym, qty, avg = o["symbol"], int(o["filled"]), float(o["avg"])
    if o["side"] == "SELL":
        cur.execute("""SELECT quantity, sold_qty, sold_value, trade_id, bought_value
                       FROM live_positions WHERE symbol = %s FOR UPDATE""", (sym,))
        row = cur.fetchone()
        if row is None:
            log.warning(f"{sym}: sold but no position in live_positions. Check manually.")
            return
        q_left = int(row[0]) - qty
        cur.execute("SELECT sold_qty, sold_value FROM live_positions WHERE symbol = %s", (sym,))
        sq, sv = cur.fetchone()
        sq, sv = int(sq) + qty, float(sv) + qty * avg
        if q_left <= 0:
            cur.execute("""UPDATE portfolio_trades SET status='CLOSED', exit_date=%s,
                           signal_exit_price=%s, actual_exit_price=%s, exit_reason=%s, pnl=%s
                           WHERE trade_id=%s""",
                        (exec_date, ref, sv / sq, o["reason"], round(sv - float(row[4]), 2), row[3]))
            cur.execute("DELETE FROM live_positions WHERE symbol = %s", (sym,))
            log.info(f"CLOSED   {sym}: booked {sv - float(row[4]):,.2f} (gross, before charges)")
        else:
            cur.execute("""UPDATE live_positions SET quantity=%s, sold_qty=%s, sold_value=%s,
                           updated_at=now() WHERE symbol=%s""", (q_left, sq, sv, sym))
    else:
        cur.execute("SELECT trade_id FROM live_positions WHERE symbol = %s FOR UPDATE", (sym,))
        exists = cur.fetchone()
        if exists:
            cur.execute("""UPDATE live_positions SET quantity = quantity + %s,
                           bought_qty = bought_qty + %s, bought_value = bought_value + %s,
                           updated_at = now() WHERE symbol=%s""", (qty, qty, qty * avg, sym))
            return
        cur.execute("""INSERT INTO portfolio_trades
                       (symbol, status, entry_date, signal_entry_price, actual_entry_price,
                        quantity, entry_reason)
                       VALUES (%s, 'OPEN', %s, %s, %s, %s, %s) RETURNING trade_id""",
                    (sym, exec_date, ref, avg, qty, o["reason"]))
        trade_id = cur.fetchone()[0]
        cur.execute("""INSERT INTO live_positions
                       (symbol, quantity, peak_price, trade_id, entry_date, bought_qty, bought_value)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                    (sym, qty, avg, trade_id, exec_date, qty, qty * avg))
        log.info(f"OPENED   {sym}: {qty} @ {avg} (trade_id {trade_id})")


def record(conn, exec_date, orders, refs):
    """Writes live_orders, applies fills to our positions, and updates plan statuses (live mode only)."""
    if not LIVE:
        return
    with conn.cursor() as cur:
        for o in orders:
            cur.execute("""INSERT INTO live_orders (exec_date, plan_id, symbol, side, quantity, limit_price,
                           reason, dhan_order_id, status, filled_qty, avg_price, message)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (exec_date, o["plan_id"], o["symbol"], o["side"], o["qty"], o["price"], o["reason"],
                         o.get("order_id"), o["status"], o.get("filled", 0), o.get("avg", 0.0),
                         o.get("message")))
            filled = int(o.get("filled", 0))
            if filled > 0:
                apply_fill(cur, o, exec_date, refs.get(o["symbol"]))
            if o["side"] == "SELL" or o.get("action") == "BUY_GOLD":
                # sells and gold buys are re-planned every day, so a partial result is simply PARTIAL/FAILED
                new = "DONE" if filled >= o["qty"] else ("FAILED" if filled == 0 else "PARTIAL")
            else:
                new = "DONE" if filled >= o["qty"] else "DEFERRED"
            cur.execute("UPDATE live_plan SET status=%s WHERE id=%s", (new, o["plan_id"]))


def set_status(conn, ids, status):
    if ids and LIVE:
        with conn.cursor() as cur:
            cur.execute("UPDATE live_plan SET status=%s WHERE id = ANY(%s)", (status, list(ids)))


# ---------------------------------------------------------------- execute (morning)
def make_order(plan_id, action, sym, sec_id, side, qty, price, reason):
    return dict(plan_id=plan_id, action=action, symbol=sym, sec_id=sec_id, side=side, qty=int(qty),
                price=tick(price), reason=reason, status="NEW", order_id=None, filled=0, avg=0.0, message=None)


def cmd_execute(today):
    if today < START_DATE:
        log.info(f"Today {today} is before START_DATE {START_DATE}. Nothing to do.")
        return 0

    with db() as conn:
        init_tables(conn)
        with conn.cursor() as cur:
            cur.execute("""SELECT id, seq, symbol, action, frac, reason, ref_price FROM live_plan
                           WHERE exec_date = %s AND status = 'PENDING' ORDER BY seq""", (today,))
            todo = cur.fetchall()
            cur.execute("""SELECT id, seq, symbol, action, frac, reason, ref_price FROM live_plan
                           WHERE status = 'DEFERRED' AND action = 'BUY_CAND' AND exec_date >= %s
                           ORDER BY exec_date, seq""", (today - timedelta(days=DEFERRED_MAX_AGE_DAYS),))
            deferred = cur.fetchall()
        if not todo and not deferred:
            log.info("No pending plan for today and no deferred buys. Nothing to do.")
            return 0

        dhan = make_dhan()
        d_hold = dhan_holdings(dhan)
        ours = load_positions(conn)
        mismatch = {s: (ours.get(s, {}).get("quantity", 0), d_hold.get(s, 0))
                    for s in set(ours) | set(d_hold)
                    if ours.get(s, {}).get("quantity", 0) != d_hold.get(s, 0)}
        if mismatch:
            log.error(f"Holdings mismatch (database vs Dhan), no orders placed: {mismatch}")
            return 1

        sec = load_sec_ids()
        refs = {}

        # ---- SELL / TRIM (stocks and gold)
        sell_rows = [r for r in todo if r[3] in ("SELL", "TRIM")]
        orders = []
        for pid, seq, sym, action, frac, reason, ref in sell_rows:
            held_q = ours.get(sym, {}).get("quantity", 0)
            q = held_q if action == "SELL" else int(math.floor(held_q * float(frac)))
            if q <= 0 or sym not in sec or ref is None:
                log.warning(f"Skipping {action} {sym}: held={held_q}, sec_id={'yes' if sym in sec else 'no'}, ref={ref}")
                set_status(conn, [pid], "FAILED")
                continue
            refs[sym] = float(ref)
            orders.append(make_order(pid, action, sym, sec[sym], "SELL", q,
                                     float(ref) * (1 - ORDER_BAND), reason))
        sell_res = run_orders(dhan, orders)
        with db() as conn2:
            record(conn2, today, sell_res, refs)

        # ---- BUY stocks (risk-on only: the plan contains BUY_CAND rows only when the filter is ON)
        ours = load_positions(conn)
        eq_count = sum(1 for s in ours if s != GOLD_SYMBOL)
        slots = N_POS - eq_count
        cand = [r for r in todo if r[3] == "BUY_CAND"] + deferred
        seen_sym, cand_rows = set(), []
        for r in cand:
            if r[2] not in seen_sym and r[2] not in ours and r[6] is not None and r[2] in sec:
                seen_sym.add(r[2])
                cand_rows.append(r)

        buy_res = []
        if slots > 0 and cand_rows:
            cash = dhan_cash(dhan)
            with conn.cursor() as cur:
                cur.execute("""SELECT DISTINCT ON (symbol) symbol, close FROM daily_candles
                               WHERE symbol = ANY(%s) ORDER BY symbol, trade_date DESC""", (list(ours.keys()),))
                last_close = {r[0]: float(r[1]) for r in cur.fetchall()}
            held_value = sum(p["quantity"] * last_close.get(s, 0.0) for s, p in ours.items())
            portfolio = cash + held_value
            targets = cand_rows[:min(slots, len(cand_rows))]
            alloc = min(cash / len(targets), CAP_NEW * portfolio) if targets else 0
            log.info(f"Stock buy budget: cash {cash:,.0f}, slots {slots}, candidates {len(cand_rows)}, "
                     f"per stock {alloc:,.0f}")
            buy_orders = []
            for pid, seq, sym, action, frac, reason, ref in targets:
                refs[sym] = float(ref)
                price = tick(float(ref) * (1 + ORDER_BAND))
                q = int(math.floor(alloc / price)) if price > 0 else 0
                if q <= 0:
                    log.info(f"Not enough cash for {sym} (price {price}, budget {alloc:,.0f}); deferred")
                    continue
                buy_orders.append(make_order(pid, action, sym, sec[sym], "BUY", q,
                                             float(ref) * (1 + ORDER_BAND), reason))
            buy_res = run_orders(dhan, buy_orders)
            with db() as conn2:
                record(conn2, today, buy_res, refs)

        # ---- BUY gold (risk-off): invest the available cash, minus a small reserve
        gold_rows = [r for r in todo if r[3] == "BUY_GOLD"]
        if gold_rows:
            pid, seq, sym, action, frac, reason, ref = gold_rows[0]
            if sym not in sec or ref is None:
                log.error(f"Gold buy skipped: sec_id={'yes' if sym in sec else 'no'}, ref={ref}. "
                          f"Check that {GOLD_SYMBOL} is in the scrip master.")
                set_status(conn, [pid], "FAILED")
            else:
                cash = dhan_cash(dhan)
                budget = cash * (1 - GOLD_CASH_RESERVE)
                price = tick(float(ref) * (1 + ORDER_BAND))
                q = int(math.floor(budget / price)) if price > 0 else 0
                log.info(f"Gold budget: cash {cash:,.2f}, budget after reserve {budget:,.2f}, "
                         f"price {price}, quantity {q}")
                if q <= 0:
                    log.info("Not enough cash to buy gold today; the next evening plan will retry.")
                    set_status(conn, [pid], "FAILED")
                else:
                    refs[sym] = float(ref)
                    gold_orders = [make_order(pid, action, sym, sec[sym], "BUY", q, price, reason)]
                    gold_res = run_orders(dhan, gold_orders)
                    with db() as conn2:
                        record(conn2, today, gold_res, refs)

        # ---- anything not bought today stays DEFERRED (stock buys only, retried for DEFERRED_MAX_AGE_DAYS days)
        bought_ids = {o["plan_id"] for o in buy_res if int(o.get("filled", 0)) > 0}
        not_bought = [r[0] for r in todo if r[3] == "BUY_CAND" and r[0] not in bought_ids]
        with db() as conn2:
            set_status(conn2, not_bought, "DEFERRED")

    log.info("=" * 60)
    log.info(f"Execution finished for {today}. Mode: {'LIVE' if LIVE else 'DRY RUN'}.")
    log.info("=" * 60)
    return 0


# ---------------------------------------------------------------- status
def cmd_status(today):
    with db() as conn:
        init_tables(conn)
        pos = load_positions(conn)
        log.info(f"Positions in database: {len(pos)}")
        for s, p in sorted(pos.items()):
            log.info(f"  {s:<14} qty {p['quantity']:>6}  entry {p['entry_date']}  peak {p['peak']}")
        with conn.cursor() as cur:
            cur.execute("""SELECT exec_date, seq, symbol, action, status, ref_price, reason FROM live_plan
                           WHERE status IN ('PENDING','DEFERRED') ORDER BY exec_date, seq""")
            rows = cur.fetchall()
        log.info(f"Pending or deferred plan rows: {len(rows)}")
        for r in rows[:60]:
            log.info(f"  {r[0]} #{r[1]:<3} {r[3]:<9} {r[2]:<14} {r[4]:<9} ref {r[5]}  {r[6]}")
    return 0


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description="Live trader")
    ap.add_argument("command", choices=["plan", "execute", "status"])
    ap.add_argument("--date", help="override today's date, YYYY-MM-DD (for testing)")
    a = ap.parse_args()
    today = date.fromisoformat(a.date) if a.date else datetime.now(IST).date()
    log.info(f"MODE: {'LIVE (orders will be sent)' if LIVE else 'DRY RUN (no orders sent)'}  |  date {today}")
    if a.command == "plan":
        return cmd_plan(today)
    if a.command == "execute":
        return cmd_execute(today)
    return cmd_status(today)


if __name__ == "__main__":
    sys.exit(main())