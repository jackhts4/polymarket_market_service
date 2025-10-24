# example.py
"""
Subscribe to two Polymarket token_ids on a single WebSocket and print best bid/ask.
"""
import asyncio
import logging

from simple_kalshi_client import SimpleKalshiClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger("example")


def on_poly_update(snapshot):
    bid = snapshot.get_best_bid()
    ask = snapshot.get_best_ask()
    if bid and ask:
        logger.info(
            f"[Kalshi] {snapshot.market_id} | "
            f"Bid {bid[0]:.3f} ({bid[1]:.0f})  | "
            f"Ask {ask[0]:.3f} ({ask[1]:.0f})  | "
            f"Spread {snapshot.get_spread():.3f}"
        )


async def main():
    client = SimpleKalshiClient(on_orderbook_update=on_poly_update)
    await client.start()

    # Replace these with two real token_ids you want to watch
    token_ids = ["KXWLEADER-25-XJIN"]

    for t in token_ids:
        await client.add_market(t)

    try:
        # Run indefinitely; Ctrl+C to stop
        while True:
            await asyncio.sleep(10)
    except KeyboardInterrupt:
        logger.info("Stopping...")
    finally:
        await client.stop()


if __name__ == "__main__":
    asyncio.run(main())
