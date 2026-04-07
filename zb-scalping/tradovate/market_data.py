"""
DOM + tape parsing from Tradovate WebSocket feed.
Translates raw WS messages into MarketState updates.
"""

import logging

from strategy.market_state import MarketState

logger = logging.getLogger(__name__)


def parse_dom_message(data: dict, state: MarketState):
    """Parse a DOM snapshot and update MarketState."""
    dom = data.get("dom") or data.get("doms", [{}])[0] if "doms" in data else data.get("dom")
    if not dom:
        return

    bids = {}
    asks = {}

    for item in dom.get("bids", []):
        bids[item["price"]] = item["size"]
    for item in dom.get("offers", dom.get("asks", [])):
        asks[item["price"]] = item["size"]

    state.update_dom(bids, asks)


def parse_quote_message(data: dict, state: MarketState):
    """Parse trade prints (quotes) and add to tape."""
    quotes = data.get("quotes", [])
    if isinstance(quotes, dict):
        quotes = [quotes]

    for q in quotes:
        price = q.get("price") or q.get("tradePrice")
        size = q.get("size") or q.get("tradeSize")
        if price is None or size is None:
            continue
        # Tradovate: aggressor side heuristic
        bid_price = q.get("bidPrice")
        ask_price = q.get("offerPrice", q.get("askPrice"))
        if bid_price and price <= bid_price:
            side = "sell"
        elif ask_price and price >= ask_price:
            side = "buy"
        else:
            side = "buy" if q.get("buyerMaker") is False else "sell"
        state.add_print(price, size, side)
