"""
Detects Absorption & Flip setups (Setup A: Long, Setup B: Short).
All thresholds come from the session calibration.
"""

from config import VISUAL_DOMINANCE_MULTIPLIER
from strategy.market_state import MarketState


class SetupDetector:
    def __init__(self, calibration: dict, state: MarketState):
        self.cal = calibration
        self.state = state
        self._absorption_start: dict | None = None

    def check(self) -> dict | None:
        """
        Returns setup dict if all conditions met, else None.
        {
          "type": "A_LONG" | "B_SHORT",
          "price": float,
          "resting_size": int,
          "absorbed_volume": int
        }
        """
        long_setup = self._check_bid_absorption()
        short_setup = self._check_ask_absorption()
        return long_setup or short_setup

    # ── Setup A: Bid Absorption Long ─────────────────────────
    def _check_bid_absorption(self) -> dict | None:
        bid_price, bid_size = self.state.inside_bid()
        if bid_price is None:
            return None

        if bid_size < self.cal["resting_threshold"]:
            return None

        neighbor_avg = self.state.neighbor_avg_size(bid_price, "bid")
        if bid_size < neighbor_avg * VISUAL_DOMINANCE_MULTIPLIER:
            return None

        recent = self.state.recent_prints(10)
        sells = [
            p for p in recent
            if p.side == "sell" and p.size >= self.cal["print_filter"]
        ]
        if len(sells) < self.cal["burst_requirement"]:
            return None
        absorbed_vol = sum(p.size for p in sells)
        if absorbed_vol < self.cal["min_absorbed_volume"]:
            return None

        # Bid held check (>= 1/3 original)
        if self._absorption_start and self._absorption_start.get("side") == "bid":
            orig = self._absorption_start["size"]
            if bid_size < orig * (1 / 3):
                return None
        else:
            self._absorption_start = {
                "side": "bid",
                "size": bid_size,
                "price": bid_price,
            }
            return None  # Need at least one prior snapshot to confirm hold

        # Tape flip — green print one tick above absorption
        one_tick_above = bid_price + (1 / 32)
        flip_prints = [
            p for p in self.state.recent_prints(5)
            if p.side == "buy" and abs(p.price - one_tick_above) < 0.001
        ]
        if not flip_prints:
            return None

        self._absorption_start = None
        return {
            "type": "A_LONG",
            "price": bid_price,
            "resting_size": bid_size,
            "absorbed_volume": absorbed_vol,
        }

    # ── Setup B: Ask Absorption Short ────────────────────────
    def _check_ask_absorption(self) -> dict | None:
        ask_price, ask_size = self.state.inside_ask()
        if ask_price is None:
            return None

        if ask_size < self.cal["resting_threshold"]:
            return None

        neighbor_avg = self.state.neighbor_avg_size(ask_price, "ask")
        if ask_size < neighbor_avg * VISUAL_DOMINANCE_MULTIPLIER:
            return None

        recent = self.state.recent_prints(10)
        buys = [
            p for p in recent
            if p.side == "buy" and p.size >= self.cal["print_filter"]
        ]
        if len(buys) < self.cal["burst_requirement"]:
            return None
        absorbed_vol = sum(p.size for p in buys)
        if absorbed_vol < self.cal["min_absorbed_volume"]:
            return None

        if self._absorption_start and self._absorption_start.get("side") == "ask":
            orig = self._absorption_start["size"]
            if ask_size < orig * (1 / 3):
                return None
        else:
            self._absorption_start = {
                "side": "ask",
                "size": ask_size,
                "price": ask_price,
            }
            return None

        one_tick_below = ask_price - (1 / 32)
        flip_prints = [
            p for p in self.state.recent_prints(5)
            if p.side == "sell" and abs(p.price - one_tick_below) < 0.001
        ]
        if not flip_prints:
            return None

        self._absorption_start = None
        return {
            "type": "B_SHORT",
            "price": ask_price,
            "resting_size": ask_size,
            "absorbed_volume": absorbed_vol,
        }
