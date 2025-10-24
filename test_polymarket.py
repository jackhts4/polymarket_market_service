# example.py
"""
Subscribe to two Polymarket token_ids on a single WebSocket and print best bid/ask.
"""
import asyncio
import logging

from polymarket_wss_client import PolymarketWssClient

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
            f"[Poly] {snapshot.market_id} | "
            f"Bid {bid[0]:.3f} ({bid[1]:.0f})  | "
            f"Ask {ask[0]:.3f} ({ask[1]:.0f})  | "
            f"Spread {snapshot.get_spread():.3f}"
        )


async def main():
    client = PolymarketWssClient(on_orderbook_update=on_poly_update)
    await client.start()

    # Replace these with two real token_ids you want to watch
    token_ids = ["84852148407996649928365892303985087984401776255778639890018658936714862865874"]

    for t in token_ids:
        await client.add_token(t)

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
