"""
Runs continuously from fill to exit.
Checks all 5 scratch signals every 0.5 seconds.
Returns exit reason if any signal fires.
"""

import asyncio
import logging
import time

from config import (
    SCRATCH_DEPLETION_PCT,
    SCRATCH_PULL_PCT,
    TAPE_DEAD_SECONDS,
    TIME_STOP_LOW_VOL,
    TIME_STOP_NORMAL,
)
from strategy.market_state import MarketState

logger = logging.getLogger(__name__)


class ScratchMonitor:
    def __init__(self, calibration: dict, state: MarketState):
        self.cal = calibration
        self.state = state

    async def monitor(
        self,
        setup_type: str,
        fill_price: float,
        fill_resting_size: int,
        fill_time: float,
        on_exit,
    ) -> None:
        """
        Polls every 0.5 seconds. Calls on_exit(reason) when triggered.
        setup_type: 'A_LONG' | 'B_SHORT'
        """
        time_stop = (
            TIME_STOP_LOW_VOL
            if self.cal["volume_assessment"] == "low"
            else TIME_STOP_NORMAL
        )

        is_long = "LONG" in setup_type
        target = fill_price + (1 / 32) if is_long else fill_price - (1 / 32)

        while True:
            await asyncio.sleep(0.5)
            elapsed = time.time() - fill_time
            book = self.state.bids if is_long else self.state.asks
            changes = self.state.dom_changes()

            # Time stop
            if elapsed >= time_stop:
                await on_exit("TIME_STOP")
                return

            # Signal 1: Rapid depletion
            current_resting = book.get(round(fill_price, 6), 0)
            if current_resting < fill_resting_size * SCRATCH_DEPLETION_PCT:
                await on_exit("SCRATCH_1_DEPLETION")
                return

            # Signal 2: Pulls on my side
            my_pulls = changes["bid_pulls"] if is_long else changes["ask_pulls"]
            if any(
                v >= fill_resting_size * SCRATCH_PULL_PCT
                for v in my_pulls.values()
            ):
                await on_exit("SCRATCH_2_PULL")
                return

            # Signal 3: Aggressive flow resumed against me
            recent = self.state.recent_prints(15)
            against = [
                p for p in recent
                if p.side == ("sell" if is_long else "buy")
                and p.size >= self.cal["print_filter"]
                and abs(p.price - fill_price) < 0.002
            ]
            if len(against) >= self.cal["burst_requirement"]:
                await on_exit("SCRATCH_3_FLOW_RESUMED")
                return

            # Signal 4: Blocking order appeared at target
            target_book = self.state.asks if is_long else self.state.bids
            blocker = target_book.get(round(target, 6), 0)
            if blocker >= self.cal["resting_threshold"] * 0.5:
                await on_exit("SCRATCH_4_BLOCKER")
                return

            # Signal 5: Tape dead
            near_prints = [
                p for p in self.state.recent_prints(TAPE_DEAD_SECONDS)
                if p.size >= self.cal["print_filter"]
                and abs(p.price - fill_price) < 0.002
            ]
            if not near_prints:
                await on_exit("SCRATCH_5_TAPE_DEAD")
                return
