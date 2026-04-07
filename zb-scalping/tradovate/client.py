"""
Handles Tradovate auth (OAuth), REST calls, and manages
two persistent WebSocket connections:
  - md_ws:    market data (DOM snapshots + tape)
  - order_ws: order routing + fill events
"""

import asyncio
import json
import logging
import time

import aiohttp
import websockets

from config import (
    TRADOVATE_APP_ID,
    TRADOVATE_APP_SECRET,
    TRADOVATE_CID,
    TRADOVATE_ORDER_WS_URL,
    TRADOVATE_PASSWORD,
    TRADOVATE_REST_URL,
    TRADOVATE_USERNAME,
    TRADOVATE_WS_URL,
)

logger = logging.getLogger(__name__)


class TradovateClient:
    def __init__(self):
        self.access_token: str | None = None
        self.token_expiry: float = 0
        self.md_ws = None  # market data WebSocket
        self.order_ws = None  # order WebSocket
        self._md_listeners: list = []
        self._order_listeners: list = []
        self._session: aiohttp.ClientSession | None = None

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def close(self):
        """Clean up connections."""
        if self.md_ws:
            await self.md_ws.close()
        if self.order_ws:
            await self.order_ws.close()
        if self._session and not self._session.closed:
            await self._session.close()

    # ── Auth ────────────────────────────────────────────────
    async def authenticate(self):
        """POST /auth/accesstokenrequest — returns bearer token."""
        session = await self._get_session()
        resp = await session.post(
            f"{TRADOVATE_REST_URL}/auth/accesstokenrequest",
            json={
                "name": TRADOVATE_USERNAME,
                "password": TRADOVATE_PASSWORD,
                "appId": TRADOVATE_APP_ID,
                "appVersion": "1.0",
                "cid": TRADOVATE_CID,
                "sec": TRADOVATE_APP_SECRET,
                "deviceId": "zb-scalper-001",
            },
        )
        data = await resp.json()
        if "accessToken" not in data:
            raise RuntimeError(f"Auth failed: {data}")
        self.access_token = data["accessToken"]
        self.token_expiry = time.time() + data.get("expirationTime", 7200000) / 1000
        logger.info("Authenticated with Tradovate (token expires in %ds)",
                     int(self.token_expiry - time.time()))
        return self.access_token

    async def ensure_auth(self):
        if not self.access_token or time.time() > self.token_expiry - 60:
            await self.authenticate()

    # ── REST ────────────────────────────────────────────────
    async def rest(self, method: str, endpoint: str, body: dict | None = None):
        await self.ensure_auth()
        session = await self._get_session()
        headers = {"Authorization": f"Bearer {self.access_token}"}
        fn = getattr(session, method.lower())
        resp = await fn(
            f"{TRADOVATE_REST_URL}/{endpoint}",
            json=body,
            headers=headers,
        )
        return await resp.json()

    # ── WebSocket connections ────────────────────────────────
    async def connect_market_data(self):
        await self.ensure_auth()
        self.md_ws = await websockets.connect(TRADOVATE_WS_URL)
        await self.md_ws.send(json.dumps({
            "op": "authorize",
            "token": self.access_token,
        }))
        auth_resp = await self.md_ws.recv()
        logger.info("Market data WS authorized: %s", auth_resp[:120])
        asyncio.create_task(self._md_recv_loop())

    async def connect_order_ws(self):
        await self.ensure_auth()
        self.order_ws = await websockets.connect(TRADOVATE_ORDER_WS_URL)
        await self.order_ws.send(json.dumps({
            "op": "authorize",
            "token": self.access_token,
        }))
        auth_resp = await self.order_ws.recv()
        logger.info("Order WS authorized: %s", auth_resp[:120])
        asyncio.create_task(self._order_recv_loop())

    async def subscribe_dom(self, symbol: str):
        """Subscribe to DOM (depth of market) updates."""
        await self.md_ws.send(json.dumps({
            "op": "subscribe",
            "args": ["md/subscribeDOM", {"symbol": symbol}],
        }))

    async def subscribe_quotes(self, symbol: str):
        """Subscribe to trade prints (tape)."""
        await self.md_ws.send(json.dumps({
            "op": "subscribe",
            "args": ["md/subscribeQuote", {"symbol": symbol}],
        }))

    # ── Receive loops ────────────────────────────────────────
    async def _md_recv_loop(self):
        try:
            async for raw in self.md_ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    logger.warning("Non-JSON market data message: %s", raw[:100])
                    continue
                for fn in self._md_listeners:
                    try:
                        await fn(msg)
                    except Exception:
                        logger.exception("Error in market data listener")
        except websockets.ConnectionClosed:
            logger.error("Market data WebSocket disconnected")

    async def _order_recv_loop(self):
        try:
            async for raw in self.order_ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    logger.warning("Non-JSON order message: %s", raw[:100])
                    continue
                for fn in self._order_listeners:
                    try:
                        await fn(msg)
                    except Exception:
                        logger.exception("Error in order event listener")
        except websockets.ConnectionClosed:
            logger.error("Order WebSocket disconnected")

    def on_market_data(self, fn):
        self._md_listeners.append(fn)
        return fn

    def on_order_event(self, fn):
        self._order_listeners.append(fn)
        return fn
