"""
CSV trade journaling. One file per month: trades/YYYY-MM.csv
"""

import csv
import os
from datetime import datetime

TRADES_DIR = os.path.join(os.path.dirname(__file__), "..", "trades")

FIELDNAMES = [
    "date",
    "entry_time",
    "setup_type",
    "resting_order_size",
    "absorbed_volume",
    "target_ticks",
    "exit_type",
    "gross_ticks",
    "commission",
    "net_pnl",
    "calibration_resting_threshold",
    "calibration_print_filter",
    "calibration_volume",
]


class TradeLogger:
    def __init__(self):
        os.makedirs(TRADES_DIR, exist_ok=True)

    def log(self, trade: dict):
        filename = datetime.now().strftime("%Y-%m") + ".csv"
        filepath = os.path.join(TRADES_DIR, filename)
        file_exists = os.path.exists(filepath)

        with open(filepath, "a", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDNAMES, extrasaction="ignore")
            if not file_exists:
                writer.writeheader()
            writer.writerow(trade)

    def daily_summary(self) -> dict:
        """Read today's trades and return summary stats."""
        filename = datetime.now().strftime("%Y-%m") + ".csv"
        filepath = os.path.join(TRADES_DIR, filename)
        if not os.path.exists(filepath):
            return {"trades": 0, "net_pnl": 0.0}

        today = datetime.now().strftime("%Y-%m-%d")
        total_pnl = 0.0
        count = 0
        winners = 0

        with open(filepath, "r") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row["date"] == today:
                    count += 1
                    pnl = float(row["net_pnl"])
                    total_pnl += pnl
                    if pnl > 0:
                        winners += 1

        return {
            "trades": count,
            "net_pnl": round(total_pnl, 2),
            "winners": winners,
            "win_rate": round(winners / count * 100, 1) if count else 0,
        }
