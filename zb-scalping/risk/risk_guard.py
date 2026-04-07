"""
Always-on risk enforcement. Runs independently of strategy.
Can flatten positions and halt trading without strategy confirmation.
"""

import logging

from config import DAILY_LOSS_LIMIT, PROFIT_LOCK_DRAWBACK, PROFIT_LOCK_PEAK

logger = logging.getLogger(__name__)


class RiskGuard:
    def __init__(self, order_manager):
        self.order_manager = order_manager
        self.daily_pnl = 0.0
        self.daily_loss = 0.0
        self.peak_pnl = 0.0
        self.consecutive_losses = 0
        self.trades_today = 0
        self.halted = False

    def record_trade(self, net_pnl: float):
        self.daily_pnl += net_pnl
        self.peak_pnl = max(self.peak_pnl, self.daily_pnl)
        self.trades_today += 1

        if net_pnl < 0:
            self.daily_loss += abs(net_pnl)
            self.consecutive_losses += 1
        else:
            self.consecutive_losses = 0

        self._check_limits()

    def _check_limits(self):
        if self.daily_loss >= DAILY_LOSS_LIMIT:
            logger.critical("DAILY LOSS LIMIT $%.2f HIT. HALTING.", DAILY_LOSS_LIMIT)
            self.halted = True

        drawback = self.peak_pnl - self.daily_pnl
        if self.peak_pnl >= PROFIT_LOCK_PEAK and drawback >= PROFIT_LOCK_DRAWBACK:
            logger.critical(
                "PROFIT LOCK: Peak $%.2f, Drawback $%.2f. HALTING.",
                self.peak_pnl, drawback,
            )
            self.halted = True

    async def emergency_flatten(self, reason: str):
        logger.critical("EMERGENCY FLATTEN: %s", reason)
        await self.order_manager.cancel_all()
        await self.order_manager.exit_at_market(reason)
        self.halted = True
