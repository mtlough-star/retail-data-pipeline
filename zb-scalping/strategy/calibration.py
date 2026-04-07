"""
Morning calibration engine.
Prompts operator for 4 observations during the first 5 minutes of session,
then locks calibration values for the day.
"""

import json
import os
from datetime import datetime

from config import DEFAULT_CALIBRATION


def run_morning_calibration() -> dict:
    """
    Interactive CLI calibration. Returns calibration dict.
    Saves to calibrations/YYYY-MM-DD.json.
    """
    print("\n── Morning Calibration ──────────────────────────")
    print("Watch the DOM for ~5 minutes, then answer:\n")

    cal = dict(DEFAULT_CALIBRATION)

    # Q1: Resting threshold
    raw = input(
        f"1. Typical large resting order size? [{cal['resting_threshold']}]: "
    ).strip()
    if raw:
        cal["resting_threshold"] = int(raw)

    # Q2: Print filter
    raw = input(
        f"2. Minimum print size worth tracking? [{cal['print_filter']}]: "
    ).strip()
    if raw:
        cal["print_filter"] = int(raw)

    # Q3: Volume assessment
    raw = input(
        "3. Volume assessment (normal / low)? [normal]: "
    ).strip().lower()
    if raw in ("normal", "low"):
        cal["volume_assessment"] = raw

    # Derive dependent values
    if cal["volume_assessment"] == "low":
        cal["max_trades_today"] = 15
        cal["time_stop_seconds"] = 30
        cal["burst_requirement"] = 2
        cal["min_absorbed_volume"] = int(cal["resting_threshold"] * 0.4)
    else:
        cal["max_trades_today"] = 25
        cal["time_stop_seconds"] = 45
        cal["burst_requirement"] = 3
        cal["min_absorbed_volume"] = int(cal["resting_threshold"] * 0.5)

    # Q4: Override min absorbed volume
    raw = input(
        f"4. Min absorbed volume to confirm setup? [{cal['min_absorbed_volume']}]: "
    ).strip()
    if raw:
        cal["min_absorbed_volume"] = int(raw)

    # Save
    cal_dir = os.path.join(os.path.dirname(__file__), "..", "calibrations")
    os.makedirs(cal_dir, exist_ok=True)
    cal_path = os.path.join(cal_dir, f"{datetime.now().strftime('%Y-%m-%d')}.json")
    with open(cal_path, "w") as f:
        json.dump(cal, f, indent=2)
    print(f"Calibration saved → {cal_path}")

    return cal
