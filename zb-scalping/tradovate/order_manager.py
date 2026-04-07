"""
All order placement goes through here.
In SIM mode: sends to demo endpoint.
In LIVE mode: sends to live endpoint.
The code is identical — the URL in config handles the switch.
"""

import asyncio
import logging
import time

from config import CONTRACTS, CONTRACT_NAME, FILL_OR_KILL_SECONDS

logger = logging.getLogger(__name__)


class OrderManager:
    def __init__(self, client, account_id: int):
        self.client = client
        self.account_id = account_id
        self.position = 0  # +1 long, -1 short, 0 flat
        self.open_order_id: int | None = None
        self.fill_price: float | None = None
        self.fill_time: float | None = None
        self._pending_fok_task: asyncio.Task | None = None

    # ── Entry ────────────────────────────────────────────────
    async def place_limit(self, side: str, price: float) -> int:
        """
        Place limit order. Side: 'Buy' | 'Sell'.
        Returns orderId. Starts fill-or-kill timer.
        """
        resp = await self.client.rest("POST", "order/placeorder", {
            "accountId": self.account_id,
            "action": side,
            "symbol": CONTRACT_NAME,
            "orderQty": CONTRACTS,
            "orderType": "Limit",
            "price": price,
            "timeInForce": "Day",
            "isAutomated": True,
        })
        order_id = resp["orderId"]
        self.open_order_id = order_id
        logger.info("Placed %s limit @ %.5f → orderId=%d", side, price, order_id)

        self._pending_fok_task = asyncio.create_task(
            self._fok_timer(order_id)
        )
        return order_id

    async def _fok_timer(self, order_id: int):
        """Cancel order if not filled within FILL_OR_KILL_SECONDS."""
        await asyncio.sleep(FILL_OR_KILL_SECONDS)
        if self.position == 0 and self.open_order_id == order_id:
            logger.info("FOK timeout — cancelling order %d", order_id)
            await self.cancel_order(order_id)

    # ── Exit ─────────────────────────────────────────────────
    async def place_target(self, price: float):
        """Resting limit at profit target, opposite side of position."""
        side = "Sell" if self.position > 0 else "Buy"
        await self.client.rest("POST", "order/placeorder", {
            "accountId": self.account_id,
            "action": side,
            "symbol": CONTRACT_NAME,
            "orderQty": CONTRACTS,
            "orderType": "Limit",
            "price": price,
            "timeInForce": "Day",
            "isAutomated": True,
        })
        logger.info("Target placed: %s @ %.5f", side, price)

    async def exit_at_market(self, reason: str):
        """Flatten position immediately. Used for stop, scratch, time exit."""
        if self.position == 0:
            return
        side = "Sell" if self.position > 0 else "Buy"
        logger.info("[EXIT] %s → %s at market", reason, side)
        await self.client.rest("POST", "order/placeorder", {
            "accountId": self.account_id,
            "action": side,
            "symbol": CONTRACT_NAME,
            "orderQty": abs(self.position),
            "orderType": "Market",
            "timeInForce": "FOK",
            "isAutomated": True,
        })

    async def cancel_order(self, order_id: int):
        await self.client.rest("POST", "order/cancelorder", {
            "orderId": order_id,
        })
        self.open_order_id = None

    async def cancel_all(self):
        await self.client.rest("POST", "order/cancelallorders", {
            "accountId": self.account_id,
        })
        self.open_order_id = None

    # ── Fill handler (called by order WS listener) ───────────
    def on_fill(self, fill_price: float, qty: int, side: str):
        self.fill_price = fill_price
        self.fill_time = time.time()
        self.position = qty if side == "Buy" else -qty
        if self._pending_fok_task:
            self._pending_fok_task.cancel()
            self._pending_fok_task = None
        logger.info("[FILL] %s %d @ %.5f", side, qty, fill_price)
