"""
Entry point. Boots all components and runs the strategy loop.
"""

import asyncio
import json
import logging
import sys
from datetime import datetime

from config import CONTRACT_NAME, DEFAULT_CALIBRATION, LIVE_TRADING, SYMBOL
from tradovate.client import TradovateClient
from tradovate.market_data import parse_dom_message, parse_quote_message
from tradovate.order_manager import OrderManager
from strategy.market_state import MarketState
from strategy.calibration import run_morning_calibration
from strategy.setup_detector import SetupDetector
from strategy.entry_gate import EntryGate
from strategy.scratch_monitor import ScratchMonitor
from risk.risk_guard import RiskGuard
from journal.trade_logger import TradeLogger

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("main")


async def main():
    mode = "LIVE" if LIVE_TRADING else "SIM"
    print(f"\n{'='*50}")
    print(f"  ZB SCALPING BOT — {mode} MODE")
    print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M CT')}")
    print(f"{'='*50}\n")

    if LIVE_TRADING:
        confirm = input("WARNING: LIVE TRADING ENABLED. Type 'CONFIRM' to proceed: ")
        if confirm != "CONFIRM":
            print("Aborted.")
            return

    # ── Boot ─────────────────────────────────────────────────
    client = TradovateClient()
    try:
        await client.authenticate()
    except Exception as e:
        log.error("Authentication failed: %s", e)
        return

    account = await client.rest("GET", "account/list")
    account_id = account[0]["id"]
    log.info("Account ID: %d", account_id)

    orders = OrderManager(client, account_id)
    state = MarketState()
    risk = RiskGuard(orders)
    trade_logger = TradeLogger()

    # ── Morning calibration ──────────────────────────────────
    cal = run_morning_calibration()
    log.info("Calibration locked: %s", json.dumps(cal))

    # ── Strategy components ──────────────────────────────────
    news_times: list[datetime] = []  # TODO: load from economic calendar feed
    detector = SetupDetector(cal, state)
    gate = EntryGate(cal, state, news_times, risk)
    scratcher = ScratchMonitor(cal, state)

    # ── Wire WebSocket data to state ─────────────────────────
    @client.on_market_data
    async def handle_md(msg):
        event = msg.get("e") or msg.get("event")
        data = msg.get("d") or msg.get("data") or msg
        if event == "md" or "dom" in data or "quotes" in data:
            if "dom" in data or "doms" in data:
                parse_dom_message(data, state)
            if "quotes" in data:
                parse_quote_message(data, state)

    @client.on_order_event
    async def handle_order(msg):
        event = msg.get("e") or msg.get("event")
        if event == "fill":
            d = msg.get("d") or msg.get("data", {})
            orders.on_fill(d["price"], d["qty"], d["action"])

    # ── Connect and subscribe ────────────────────────────────
    await client.connect_market_data()
    await client.connect_order_ws()
    await client.subscribe_dom(SYMBOL)
    await client.subscribe_quotes(SYMBOL)

    log.info("Connected. Waiting for setups...")

    # ── Main loop ────────────────────────────────────────────
    last_rejected_setup = None

    try:
        while True:
            await asyncio.sleep(0.1)

            if risk.halted:
                log.warning("Risk halt active. Shutting down.")
                break

            if orders.position != 0:
                continue  # scratch monitor handles exit

            setup = detector.check()
            if setup is None:
                continue

            approved, reason = gate.approve(setup)
            if not approved:
                setup_key = (setup["type"], round(setup["price"], 6))
                if setup_key != last_rejected_setup:
                    log.info("Setup rejected: %s — %s", setup["type"], reason)
                    last_rejected_setup = setup_key
                continue
            last_rejected_setup = None

            # ── Determine target ─────────────────────────────
            use_2tick = (
                setup["resting_size"] >= cal["resting_threshold"] * 2
                and setup["absorbed_volume"] >= cal["min_absorbed_volume"] * 2
            )
            target_ticks = 2 if use_2tick else 1
            tick = 1 / 32
            if setup["type"] == "A_LONG":
                entry_price = setup["price"]
                target_price = entry_price + (target_ticks * tick)
            else:
                entry_price = setup["price"]
                target_price = entry_price - (target_ticks * tick)

            log.info(
                "[SETUP] %s @ %.5f | Target: +%dt | Resting: %d | Absorbed: %d",
                setup["type"], entry_price, target_ticks,
                setup["resting_size"], setup["absorbed_volume"],
            )

            # ── Place entry limit ─────────────────────────────
            order_id = await orders.place_limit(
                "Buy" if "LONG" in setup["type"] else "Sell",
                entry_price,
            )

            # ── Wait for fill ─────────────────────────────────
            fill_wait = 0.0
            while orders.position == 0 and fill_wait < FILL_OR_KILL_WAIT:
                await asyncio.sleep(0.5)
                fill_wait += 0.5
            if orders.position == 0:
                continue  # FOK timer already cancelled it

            # ── Place target ──────────────────────────────────
            await orders.place_target(target_price)
            fill_resting = setup["resting_size"]
            fill_time = orders.fill_time
            fill_price = orders.fill_price

            # ── Run scratch monitor ───────────────────────────
            exit_reason = None

            async def on_exit(reason: str):
                nonlocal exit_reason
                exit_reason = reason
                await orders.cancel_all()
                await orders.exit_at_market(reason)

            await scratcher.monitor(
                setup["type"], fill_price, fill_resting, fill_time, on_exit,
            )

            # ── Log trade ─────────────────────────────────────
            if exit_reason is None:
                exit_reason = "TARGET"

            gross_ticks = (
                (orders.fill_price - fill_price) / tick
                if "LONG" in setup["type"]
                else (fill_price - orders.fill_price) / tick
            )
            net_pnl = (gross_ticks * 31.25) - 2.50
            risk.record_trade(net_pnl)

            trade_logger.log({
                "date": datetime.now().strftime("%Y-%m-%d"),
                "entry_time": datetime.fromtimestamp(fill_time).strftime("%H:%M:%S"),
                "setup_type": setup["type"],
                "resting_order_size": fill_resting,
                "absorbed_volume": setup["absorbed_volume"],
                "target_ticks": target_ticks,
                "exit_type": exit_reason,
                "gross_ticks": round(gross_ticks, 2),
                "commission": 2.50,
                "net_pnl": round(net_pnl, 2),
                "calibration_resting_threshold": cal["resting_threshold"],
                "calibration_print_filter": cal["print_filter"],
                "calibration_volume": cal["volume_assessment"],
            })

            log.info(
                "[TRADE] Exit: %s | Gross: %+.0ft | Net: $%+.2f | Day P&L: $%+.2f",
                exit_reason, gross_ticks, net_pnl, risk.daily_pnl,
            )
            orders.position = 0

    except KeyboardInterrupt:
        log.info("Keyboard interrupt — shutting down")
    finally:
        if orders.position != 0:
            await risk.emergency_flatten("SHUTDOWN")
        await client.close()
        summary = trade_logger.daily_summary()
        log.info("Daily summary: %s", json.dumps(summary))


# Fill-or-kill wait mirrors the config timeout
FILL_OR_KILL_WAIT = 10.0

if __name__ == "__main__":
    asyncio.run(main())
