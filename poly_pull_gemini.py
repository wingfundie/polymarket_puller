import requests, pandas as pd, time, sqlite3, re, json, random
from typing import Dict, List, Any, Optional, Tuple
import plotly.express as px
import plotly.graph_objects as go
# ==============================
# Config
# ==============================
CLOB_URL = "https://clob.polymarket.com"
# NEW: Define separate database names
HOURLY_DB_NAME = "polymarket_data_hourly.db"
DAILY_DB_NAME = "polymarket_data_daily.db"
META_DB_NAME = "polymarket_meta.db"

REQUEST_TIMEOUT = 15
RETRIES = 3
BACKOFF_SEC = 0.8
MAX_PAGES = 80
PAGE_SLEEP = 0.21
USER_AGENT = "poly-tokenid-puller/4.0 (+https://github.com/you)"

# ==============================
# Session
# ==============================
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})

# ==============================
# Utils
# ==============================
def sanitize_table_name(name: str) -> str:
    name = re.sub(r"[^\w\s]", "", str(name))
    name = re.sub(r"\s+", "_", name)
    return name[:120]

def _retry_get(url: str, params: Optional[dict] = None) -> Optional[requests.Response]:
    for attempt in range(1, RETRIES + 1):
        try:
            r = SESSION.get(url, params=params, timeout=REQUEST_TIMEOUT)
            r.raise_for_status()
            return r
        except requests.exceptions.RequestException as e:
            if hasattr(e, 'response') and e.response is not None and e.response.status_code == 429:
                print(f"     - Rate limited (429). Waiting longer before retry {attempt}/{RETRIES}...")
                time.sleep(BACKOFF_SEC * attempt * 5)
            else:
                print(f"     - GET attempt {attempt}/{RETRIES} failed: {e}")
                time.sleep(BACKOFF_SEC * attempt)
    return None

def resample_df(df: pd.DataFrame, freq_code: str) -> pd.DataFrame:
    mapping = {"1H": "H", "1D": "D"}
    pfreq = mapping.get(freq_code.upper(), freq_code)
    df = df.tz_localize("UTC") if df.index.tz is None else df
    out = df.resample(pfreq).last().ffill()
    out.index.name = "timestamp"
    return out

# ==============================
# DB helpers
# ==============================
def save_to_db(market_data: Dict[str, pd.DataFrame], db_name: str, output_freq: str):
    """MODIFIED: Saves data for a single, specified frequency."""
    if not market_data:
        print(f"\nNo new market data to save for {output_freq} frequency.")
        return
    print(f"\nSaving {output_freq} time series into '{db_name}'...")
    with sqlite3.connect(db_name) as conn:
        for title, df in market_data.items():
            base = sanitize_table_name(title)
            table_name = f"{base}_{output_freq}"
            resampled_df = resample_df(df, output_freq)
            resampled_df.to_sql(table_name, conn, if_exists="replace", index=True)
            print(f"   - wrote {table_name} ({len(resampled_df)} rows)")
    print(f"Done saving {output_freq} time series.")

def ensure_meta_schema(conn: sqlite3.Connection):
    cur = conn.cursor()
    cur.execute("""
    CREATE TABLE IF NOT EXISTS market_tokens (
        condition_id  TEXT PRIMARY KEY, title TEXT, market_slug TEXT,
        yes_token_id  TEXT, no_token_id TEXT, outcomes_json TEXT, status TEXT,
        active INTEGER, closed INTEGER, last_seen_at TEXT
    );
    """)

def bulk_upsert_market_meta(db_name: str, items: List[Dict[str, Any]]):
    with sqlite3.connect(db_name) as conn:
        ensure_meta_schema(conn)
        sql = """
            INSERT INTO market_tokens (condition_id, title, market_slug, yes_token_id, no_token_id, outcomes_json, status, active, closed, last_seen_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
            ON CONFLICT(condition_id) DO UPDATE SET
                title = excluded.title, market_slug = excluded.market_slug, yes_token_id = excluded.yes_token_id, no_token_id = excluded.no_token_id,
                outcomes_json = excluded.outcomes_json, status = excluded.status, active = excluded.active, closed = excluded.closed, last_seen_at = excluded.last_seen_at;
        """
        rows = [(
            str(m.get("condition_id") or ""), m.get("question") or m.get("market_slug") or "", str(m.get("market_slug") or ""),
            m.get("_yes_token_id"), m.get("_no_token_id"), json.dumps(m.get("_outcomes") or []),
            str(m.get("status") or ("active" if m.get("active") else "closed")),
            1 if bool(m.get("active", False)) else 0, 1 if bool(m.get("closed", False)) else 0
        ) for m in items]
        conn.executemany(sql, rows)
        conn.commit()
    print(f"Token-id mapping upsert to '{db_name}' complete.")


def list_db_tables(db_name: str) -> List[str]: 
    """Lists all tables in the specified SQLite database.""" 
    conn = sqlite3.connect(db_name) 
    cursor = conn.cursor() 
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table';") 
    tables = [table[0] for table in cursor.fetchall()] 
    conn.close() 
    return tables 

def read_table_from_db(table_name: str, db_name: str) -> Optional[pd.DataFrame]: 
    """Reads a specific table from the SQLite database into a pandas DataFrame.""" 
    print(f"\nReading table '{table_name}' from '{db_name}'...") 
    conn = sqlite3.connect(db_name) 
    try: # The index_col='timestamp' is crucial to correctly parse the datetime index 
        df = pd.read_sql_query(f"SELECT * FROM \"{table_name}\"", 
                               conn, index_col='timestamp') 
        print(" - Successfully read data.") 
        return df 
    except Exception as e: 
        print(f" - Error reading table: {e}") 
        return None 
    finally: conn.close()

def print_tables(db_name: str, group_by_market: bool = True, limit: int | None = None) -> list[str]:
    """
    Print out the SQLite tables. Optionally group by market (base name without _freq).
    Returns the full flat list of table names (useful for other calls).
    """
    tables = list_db_tables(db_name)
    if not tables:
        print("(no tables found)")
        return []

    if not group_by_market:
        to_show = tables[:limit] if limit else tables
        print("\nTables:")
        for t in to_show:
            print(f"- {t}")
        print(f"\nTotal tables: {len(tables)}")
        return tables

    # group by base name
    groups: dict[str, list[str]] = {}
    for t in tables:
        base = t.rsplit("_", 1)[0] if "_" in t else t
        groups.setdefault(base, []).append(t)

    bases = sorted(groups.keys())
    if limit:
        bases = bases[:limit]

    print("\nMarkets & their tables:")
    for b in bases:
        nice = b.replace("_", " ")
        freqs = sorted(groups[b], key=lambda s: s.split("_")[-1])
        print(f"• {nice}")
        for f in freqs:
            print(f"   - {f}")
    print(f"\nTotal markets: {len(groups)} | Total tables: {len(tables)}")
    return tables
# ==============================
# CLOB API Interaction
# ==============================
def get_markets(limit: int = 100, active_only: bool = True) -> List[Dict[str, Any]]:
    url = f"{CLOB_URL}/markets"
    out: List[Dict[str, Any]] = []
    next_cursor = ""
    pages = 0
    print("Loading CLOB /markets...")
    while len(out) < limit and pages < MAX_PAGES:
        params = {"next_cursor": next_cursor} if next_cursor else {}
        r = _retry_get(url, params)
        if r is None: break
        payload = r.json() or {}
        data, nxt = payload.get("data") or [], payload.get("next_cursor", "")
        print(f"   · Fetched market page {pages+1}: {len(data)} items.")
        if not data or not nxt or nxt == "LTE=": break
        if active_only:
            data = [m for m in data if bool(m.get("active", False)) and not bool(m.get("closed", False))]
        out.extend(data)
        next_cursor = nxt
        pages += 1
        time.sleep(PAGE_SLEEP)
    print(f"Loaded {len(out)} markets (requested {limit}).")
    return out[:limit]

def yes_no_token_ids(market: Dict[str, Any]) -> Optional[Tuple[str, str, List[str]]]:
    tokens = market.get("tokens") or []
    if len(tokens) < 2: return None
    yes_id, no_id, outcomes = None, None, []
    for tok in tokens:
        outcome, tid = str(tok.get("outcome", "")).strip(), str(tok.get("token_id", "")).strip()
        if outcome: outcomes.append(outcome)
        if not tid: continue
        if outcome.lower() == "yes": yes_id = tid
        elif outcome.lower() == "no": no_id = tid
    if not (yes_id and no_id):
        tids = [str(t.get("token_id", "")) for t in tokens[:2]]
        if len(tids) == 2 and all(tids): yes_id, no_id = tids[0], tids[1]
        else: return None
    return yes_id, no_id, outcomes or ["Yes", "No"]

def fetch_full_token_history(token_id: str, fidelity_minutes: int) -> Optional[pd.DataFrame]:
    """Fetches full history using interval=max, which is suitable for this API."""
    params = {"market": token_id, "interval": "max", "fidelity": fidelity_minutes}
    print(f"   - Fetching history (fidelity={fidelity_minutes}m) for token: {token_id}")
    r = _retry_get(f"{CLOB_URL}/prices-history", params)
    if r is None: return None
    hist = (r.json() or {}).get("history") or []
    if not hist:
        print("     · API returned no history data for this fidelity.")
        return None
    df = pd.DataFrame(hist).rename(columns={"t": "timestamp", "p": "price"})
    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="s", utc=True)
    print(f"     · Success: got {len(df)} rows.")
    return df.set_index("timestamp").sort_index()

def merge_yes_no(yes_df: Optional[pd.DataFrame], no_df: Optional[pd.DataFrame]) -> Optional[pd.DataFrame]:
    if yes_df is None and no_df is None: return None
    if yes_df is None:
        out = no_df.copy(); out.rename(columns={"price": "no_price"}, inplace=True); out["yes_price"] = 1.0 - out["no_price"]
        return out[["yes_price", "no_price"]]
    if no_df is None:
        out = yes_df.copy(); out.rename(columns={"price": "yes_price"}, inplace=True); out["no_price"] = 1.0 - out["yes_price"]
        return out[["yes_price", "no_price"]]
    out = pd.merge(yes_df.add_suffix('_yes'), no_df.add_suffix('_no'), how="outer", left_index=True, right_index=True)
    out.rename(columns={"price_yes": "yes_price", "price_no": "no_price"}, inplace=True)
    return out.sort_index().ffill().bfill()[["yes_price", "no_price"]]

# ==============================
# Orchestration
# ==============================
def fetch_and_prepare_markets(top_n: int) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """NEW: Fetches market list and prepares metadata for saving and processing."""
    prepared_markets, meta_items = [], []
    markets = get_markets(limit=top_n, active_only=True)
    
    for m in markets:
        ids = yes_no_token_ids(m)
        if not ids:
            continue
        yes_id, no_id, outcomes = ids
        title = m.get("question") or m.get("market_slug") or f"Market {m.get('condition_id')}"
        
        market_info = {
            "title": title,
            "yes_token_id": yes_id,
            "no_token_id": no_id
        }
        prepared_markets.append(market_info)
        
        meta_items.append({
            "condition_id": m.get("condition_id"), "question": title, "market_slug": m.get("market_slug"),
            "_yes_token_id": yes_id, "_no_token_id": no_id, "_outcomes": outcomes,
            "status": m.get("status"), "active": m.get("active"), "closed": m.get("closed"),
        })
    return prepared_markets, meta_items

def fetch_timeseries_for_markets(prepared_markets: List[Dict[str, Any]], fidelity_minutes: int) -> Dict[str, pd.DataFrame]:
    """NEW: Iterates through a prepared list of markets to fetch their timeseries."""
    timeseries_data = {}
    for i, market_info in enumerate(prepared_markets):
        title = market_info["title"]
        yes_id = market_info["yes_token_id"]
        no_id = market_info["no_token_id"]
        
        print(f"\n({i+1}/{len(prepared_markets)}) Fetching: {title}")
        
        yes_df = fetch_full_token_history(yes_id, fidelity_minutes=fidelity_minutes)
        no_df  = fetch_full_token_history(no_id, fidelity_minutes=fidelity_minutes)
        
        df = merge_yes_no(yes_df, no_df)
        if df is None or df.empty:
            print("   - Empty timeseries; skipping.")
            continue
        
        timeseries_data[title] = df
        print(f"   - Final merged rows: {len(df)}")
        time.sleep(PAGE_SLEEP) # Politeness sleep between markets
        
    return timeseries_data


def plot_tables(t, db_name = 'polymarket_data_daily.db', show_no = True):

    print(f"  - {t}")
    df = read_table_from_db(t, db_name)
    if df is None or df.empty:
        print(f"    · skip empty: {t}")
        return None

    base = t.rsplit("_", 1)[0] if "_" in t else t
    title = base.replace("_", " ")

    fig = go.Figure()
    if "yes_price" in df.columns:
        fig.add_trace(go.Scatter(x=df.index, y=df["yes_price"], mode="lines", name="Yes"))
    if show_no and "no_price" in df.columns:
        fig.add_trace(go.Scatter(x=df.index, y=df["no_price"], mode="lines", name="No"))

    fig.update_layout(
        title=title,
        xaxis_title="Time (UTC)",
        yaxis_title="Price",
        # legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        margin=dict(l=40, r=20, t=60, b=40),
        width=900,
        height=600,
    )
    fig.show()

# ==============================
# Runner
# ==============================
if __name__ == "__main__":
    pd.set_option("display.width", 140)
    pd.set_option("display.max_columns", 20)
    
    TOP_N_MARKETS = 50
    
    # --- Step 1: Fetch Market Metadata and save to its own database ---
    print("--- STEP 1: FETCHING MARKET METADATA ---")
    prepared_markets, meta_items = fetch_and_prepare_markets(top_n=TOP_N_MARKETS)
    if meta_items:
        bulk_upsert_market_meta(META_DB_NAME, meta_items)
        
    # --- Step 2: Run HOURLY Data Pull and save to hourly DB ---
    print("\n--- STEP 2: STARTING HOURLY DATA PULL ---")
    hourly_data = fetch_timeseries_for_markets(
        prepared_markets=prepared_markets,
        fidelity_minutes=60  # 60 minutes = 1 hour
    )
    save_to_db(hourly_data, HOURLY_DB_NAME, output_freq="1H")
    
    # --- Step 3: Run DAILY Data Pull and save to daily DB ---
    print("\n--- STEP 3: STARTING DAILY DATA PULL ---")
    daily_data = fetch_timeseries_for_markets(
        prepared_markets=prepared_markets,
        fidelity_minutes=1440 # 1440 minutes = 1 day
    )
    save_to_db(daily_data, DAILY_DB_NAME, output_freq="1D")

    print("\n--- PROCESS COMPLETE ---")
    print(f"Hourly data saved to: {HOURLY_DB_NAME}")
    print(f"Daily data saved to: {DAILY_DB_NAME}")
    print(f"Metadata for {len(meta_items)} markets saved to: {META_DB_NAME}")