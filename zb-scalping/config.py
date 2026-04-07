import os
from dotenv import load_dotenv

load_dotenv()

# ── Execution Mode ──────────────────────────────────────────
LIVE_TRADING = False  # ← ONLY FLAG TO CHANGE. False = sim, True = live.

# ── Tradovate ───────────────────────────────────────────────
TRADOVATE_USERNAME = os.getenv("TRADOVATE_USERNAME")
TRADOVATE_PASSWORD = os.getenv("TRADOVATE_PASSWORD")
TRADOVATE_APP_ID = os.getenv("TRADOVATE_APP_ID")
TRADOVATE_APP_SECRET = os.getenv("TRADOVATE_APP_SECRET")
TRADOVATE_CID = os.getenv("TRADOVATE_CID")

# Base URLs flip automatically with LIVE_TRADING flag
TRADOVATE_REST_URL = (
    "https://live.tradovate.com/v1"
    if LIVE_TRADING
    else "https://demo.tradovate.com/v1"
)
TRADOVATE_WS_URL = (
    "wss://md.tradovate.com/v1/websocket"
    if LIVE_TRADING
    else "wss://md-demo.tradovate.com/v1/websocket"
)
TRADOVATE_ORDER_WS_URL = (
    "wss://live.tradovate.com/v1/websocket"
    if LIVE_TRADING
    else "wss://demo.tradovate.com/v1/websocket"
)

# ── Contract ────────────────────────────────────────────────
SYMBOL = "ZB"
CONTRACT_NAME = "ZBU5"  # Update to front month
TICK_VALUE = 31.25
POINT_VALUE = 1000.00
TICKS_PER_POINT = 32
CONTRACTS = 1  # Scale via Section 11 criteria

# ── Commissions ─────────────────────────────────────────────
COMMISSION_ACTIVE = 2.50  # Tradovate Active Trader
COMMISSION_STANDARD = 4.50

# ── Session (Central Time) ──────────────────────────────────
SESSION_START = "07:25"
SESSION_END = "13:45"

# ── Risk ────────────────────────────────────────────────────
DAILY_LOSS_LIMIT = 200.00
MAX_TRADES_NORMAL = 25
MAX_TRADES_LOW_VOL = 15
PROFIT_LOCK_PEAK = 150.00  # lock activates above this
PROFIT_LOCK_DRAWBACK = 75.00  # stop if drawback from peak exceeds this

# ── Order Timing ────────────────────────────────────────────
FILL_OR_KILL_SECONDS = 10
TIME_STOP_NORMAL = 45
TIME_STOP_LOW_VOL = 30
NEWS_EXCLUSION_MINS = 5

# ── Scratch Signals ─────────────────────────────────────────
SCRATCH_DEPLETION_PCT = 0.50  # exit if resting < 50% of fill-time size
SCRATCH_PULL_PCT = 0.30  # pulls/adds column: 30%+ pull on your side
TAPE_DEAD_SECONDS = 5

# ── Visual Dominance Heuristic ──────────────────────────────
VISUAL_DOMINANCE_MULTIPLIER = 1.5

# ── Default Calibration (overridden every morning) ──────────
DEFAULT_CALIBRATION = {
    "resting_threshold": 300,
    "print_filter": 50,
    "burst_requirement": 3,
    "min_absorbed_volume": 150,
    "max_trades_today": 25,
    "time_stop_seconds": 45,
    "volume_assessment": "normal",
}
