"""
Maintains a live snapshot of:
  - DOM: {price: size} for bids and asks
  - Tape: rolling buffer of recent prints
  - Delta: cumulative buy vs sell volume
  - Pulls/Adds: tracks voluntary order changes (not fills)
"""

import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque


@dataclass
class Print:
    price: float
    size: int
    side: str  # 'buy' | 'sell'
    timestamp: float = field(default_factory=time.time)


class MarketState:
    def __init__(self, tape_window: int = 30):
        self.bids: dict[float, int] = {}
        self.asks: dict[float, int] = {}
        self.tape: Deque[Print] = deque(maxlen=200)
        self._prev_bids: dict[float, int] = {}
        self._prev_asks: dict[float, int] = {}
        self.tape_window = tape_window  # seconds to keep in active window

    # ── DOM Updates ──────────────────────────────────────────
    def update_dom(self, bids: dict, asks: dict):
        """Called on each DOM snapshot from WebSocket."""
        self._prev_bids = dict(self.bids)
        self._prev_asks = dict(self.asks)
        self.bids = bids
        self.asks = asks

    def dom_changes(self) -> dict:
        """
        Returns voluntary pulls and adds (size changes not caused by fills).
        A 'pull' = size decreased without a print at that price.
        An 'add'  = size increased.
        """
        changes = {"bid_pulls": {}, "bid_adds": {}, "ask_pulls": {}, "ask_adds": {}}
        for price, size in self.bids.items():
            prev = self._prev_bids.get(price, 0)
            if size < prev:
                changes["bid_pulls"][price] = prev - size
            elif size > prev:
                changes["bid_adds"][price] = size - prev
        for price, size in self.asks.items():
            prev = self._prev_asks.get(price, 0)
            if size < prev:
                changes["ask_pulls"][price] = prev - size
            elif size > prev:
                changes["ask_adds"][price] = size - prev
        return changes

    # ── Tape Updates ─────────────────────────────────────────
    def add_print(self, price: float, size: int, side: str):
        self.tape.append(Print(price, size, side))

    def recent_prints(self, seconds: float | None = None) -> list[Print]:
        cutoff = time.time() - (seconds or self.tape_window)
        return [p for p in self.tape if p.timestamp >= cutoff]

    # ── Helpers ──────────────────────────────────────────────
    def inside_bid(self) -> tuple[float | None, int]:
        if not self.bids:
            return (None, 0)
        price = max(self.bids)
        return (price, self.bids[price])

    def inside_ask(self) -> tuple[float | None, int]:
        if not self.asks:
            return (None, 0)
        price = min(self.asks)
        return (price, self.asks[price])

    def spread_ticks(self) -> int:
        bid, _ = self.inside_bid()
        ask, _ = self.inside_ask()
        if bid is None or ask is None:
            return 99
        return round((ask - bid) / (1 / 32))

    def neighbor_avg_size(self, price: float, side: str, levels: int = 3) -> float:
        """
        Average size of `levels` nearest neighbors (excluding `price` itself).
        Used for visual dominance heuristic.
        """
        book = self.bids if side == "bid" else self.asks
        neighbors = sorted(
            [(abs(p - price), s) for p, s in book.items() if p != price]
        )[:levels]
        if not neighbors:
            return 1
        return sum(s for _, s in neighbors) / len(neighbors)
