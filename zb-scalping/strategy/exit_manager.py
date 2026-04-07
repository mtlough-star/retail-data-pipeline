"""
Target, stop, time, and scratch exits.
Coordinates between ScratchMonitor signals and OrderManager execution.
"""

import logging

from config import TICK_VALUE
from tradovate.order_manager import OrderManager

logger = logging.getLogger(__name__)

TICK = 1 / 32


async def handle_exit(
    order_manager: OrderManager,
    setup_type: str,
    fill_price: float,
    target_ticks: int,
    exit_reason: str,
) -> dict:
    """
    Execute exit and return trade result dict.
    Called after scratch monitor fires or target fills.
    """
    is_long = "LONG" in setup_type

    if exit_reason == "TARGET":
        # Target already filled via resting limit
        exit_price = fill_price + (target_ticks * TICK) if is_long else fill_price - (target_ticks * TICK)
        gross_ticks = target_ticks
    else:
        # Scratch / time / stop exit at market
        await order_manager.cancel_all()
        await order_manager.exit_at_market(exit_reason)
        # Approximate exit at fill_price (actual fill comes from WS)
        exit_price = fill_price
        gross_ticks = 0

    net_pnl = (gross_ticks * TICK_VALUE) - 2.50

    return {
        "exit_reason": exit_reason,
        "exit_price": exit_price,
        "gross_ticks": gross_ticks,
        "net_pnl": round(net_pnl, 2),
    }
