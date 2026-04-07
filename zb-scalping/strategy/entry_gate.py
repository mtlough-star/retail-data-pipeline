"""
All pre-trade filters from Section 8 + Section 10 checklist.
Returns (approved: bool, reason: str).
"""

import datetime

from config import (
    DAILY_LOSS_LIMIT,
    MAX_TRADES_LOW_VOL,
    MAX_TRADES_NORMAL,
    NEWS_EXCLUSION_MINS,
    SESSION_END,
    SESSION_START,
)
from strategy.market_state import MarketState


class EntryGate:
    def __init__(self, calibration: dict, state: MarketState,
                 news_times: list, risk_guard):
        self.cal = calibration
        self.state = state
        self.news_times = news_times  # list of datetime objects
        self.risk = risk_guard

    def approve(self, setup: dict) -> tuple[bool, str]:
        checks = [
            self._check_session(),
            self._check_spread(),
            self._check_news(),
            self._check_risk(),
            self._check_no_blocker(setup),
            self._check_flickering(),
        ]
        for approved, reason in checks:
            if not approved:
                return False, reason
        return True, "OK"

    def _check_session(self) -> tuple[bool, str]:
        now = datetime.datetime.now().strftime("%H:%M")
        ok = SESSION_START <= now <= SESSION_END
        return ok, f"Outside session hours ({now})"

    def _check_spread(self) -> tuple[bool, str]:
        ticks = self.state.spread_ticks()
        return ticks <= 1, f"Spread = {ticks} ticks (need 1)"

    def _check_news(self) -> tuple[bool, str]:
        now = datetime.datetime.now()
        for news_dt in self.news_times:
            diff = abs((news_dt - now).total_seconds() / 60)
            if diff <= NEWS_EXCLUSION_MINS:
                return False, f"News in {diff:.1f} min"
        return True, ""

    def _check_risk(self) -> tuple[bool, str]:
        if self.risk.daily_loss >= DAILY_LOSS_LIMIT:
            return False, "Daily loss limit hit"
        if self.risk.consecutive_losses >= 3:
            return False, "3 consecutive losses — take a break"
        max_trades = (
            MAX_TRADES_LOW_VOL
            if self.cal["volume_assessment"] == "low"
            else MAX_TRADES_NORMAL
        )
        if self.risk.trades_today >= max_trades:
            return False, f"Max trades ({max_trades}) reached"
        return True, ""

    def _check_no_blocker(self, setup: dict) -> tuple[bool, str]:
        """Check for large blocking order at profit target price."""
        target_price = (
            setup["price"] + 1 / 32
            if "LONG" in setup["type"]
            else setup["price"] - 1 / 32
        )
        book = self.state.asks if "LONG" in setup["type"] else self.state.bids
        blocker = book.get(round(target_price, 6), 0)
        threshold = self.cal["resting_threshold"] * 0.5
        if blocker >= threshold:
            return False, f"Blocking order {blocker} at target"
        return True, ""

    def _check_flickering(self) -> tuple[bool, str]:
        """3+ pull/re-places in last 60 seconds = skip."""
        changes = self.state.dom_changes()
        pulls = list(changes["bid_pulls"].values()) + list(changes["ask_pulls"].values())
        adds = list(changes["bid_adds"].values()) + list(changes["ask_adds"].values())
        if len(pulls) >= 3 and len(adds) >= 3:
            return False, "Flickering detected (3+ pull/re-place events)"
        return True, ""
