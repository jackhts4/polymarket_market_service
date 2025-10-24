import ssl
import certifi
import asyncio
import json
import logging
from typing import Dict, Set, Optional, Callable, Tuple
from decimal import Decimal
import websockets
from datetime import datetime
from pprint import pprint

from orderbook_types import OrderbookSnapshot
from decimal import Decimal
from datetime import datetime

def _to_dec(x) -> Decimal:
    return Decimal(str(x))

def _levels_to_dict(levels):
    """[(price,size)] -> {price: size} with Decimal keys/values."""
    return {p: s for p, s in levels}

def _norm_side(side: str) -> str:
    s = (side or "").upper()
    # Polymarket uses BUY for bids, SELL for asks
    if s in ("BID", "BUY"):
        return "BID"
    if s in ("ASK", "SELL"):
        return "ASK"
    return s



logger = logging.getLogger(__name__)
ws_url = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

class PolymarketWssClient:
    def __init__(self, on_orderbook_update: Optional[Callable[[OrderbookSnapshot], None]] = None):
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.orderbooks: Dict[str, OrderbookSnapshot] = {}
        self.subscribed_tokens: Set[str] = set()
        self.on_orderbook_update = on_orderbook_update
        self.running = False
        self.ws_task: Optional[asyncio.Task] = None
        self.ssl_context = ssl.create_default_context()
        self.ssl_context.load_verify_locations(cafile=certifi.where())

    async def start(self):
        if self.running:
            logger.warning("Polymarket Wss already running")
            return
        self.running = True
        self.ws_task = asyncio.create_task(self._maintain_connection())
        logger.info("Polymarket client started")

    async def stop(self):
        self.running = False
        if self.ws_task:
            self.ws_task.cancel()
            try:
                await self.ws_task
            except asyncio.CancelledError:
                pass
        if self.ws:
            await self.ws.close()
            self.ws = None
        logger.info("Polymarket Wss stopped")

    async def add_token(self, token_id: str):
        if token_id in self.subscribed_tokens: return
        
        self.subscribed_tokens.add(token_id)
        await self._subscribe(token_id)
        logger.info(f"Added Polymarket token {token_id}")

    async def remove_token(self, token_id: str):
        if token_id in self.subscribed_tokens:
            self.subscribed_tokens.remove(token_id)
        self.orderbooks.pop(token_id, None)
        logger.info(f"Removed Polymarket token {token_id}")

    def get_orderbook(self, token_id: str) -> Optional[OrderbookSnapshot]:
        return self.orderbooks.get(token_id)

    def get_all_orderbooks(self) -> Dict[str, OrderbookSnapshot]:
        return self.orderbooks.copy()

    async def _maintain_connection(self):
        while self.running:
            try:
                async with websockets.connect(ws_url, ssl=self.ssl_context) as ws:
                    self.ws = ws
                    logger.info("Connected to Polymarket WebSocket")

                    for token in list(self.subscribed_tokens):
                        await self._subscribe(token)

                    async for message in ws:
                        try:
                            data = json.loads(message)
                            self._process_message(data)
                        except Exception as e:
                            logger.error(f"Error processing Polymarket message: {e}")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in Polymarket connection: {e}")
                await asyncio.sleep(5)  # backoff before reconnect
        self.ws = None

    async def _subscribe(self, token_id: str = None):
        if not self.ws:
            return
        if not self.subscribed_tokens:
            logger.info("No Polymarket tokens to subscribe to yet")
            return

        payload = {
            "assets_ids": [token_id],
            "type": "market",
        }

        try:
            await self.ws.send(json.dumps(payload))
            if token_id:
                logger.info(f"Subscribed to Polymarket token {token_id}")
            else:
                logger.info(f"Subscribed to {len(self.subscribed_tokens)} Polymarket token(s)")
        except Exception as e:
            logger.error(f"Failed to send Polymarket subscription: {e}")


    def _process_message(self, data):
        print(data)
        if isinstance(data, list):
            for item in data:
                self._process_message(item)
            return

        if not isinstance(data, dict):
            return

        event_type = data.get("event_type")

        if event_type == "book":
            self._handle_orderbook_snapshot(data)
        elif event_type == "price_change":
            self._handle_orderbook_delta(data)

    def _handle_orderbook_delta(self, data):
        changes = data.get("price_changes", [])
        if not changes:
            return

        for ch in changes:
            aid = str(ch.get("asset_id") or "")
            if not aid or aid not in self.subscribed_tokens:
                continue

            ob = self.orderbooks.get(aid)
            if not ob:
                continue

            # Work in dict form for upsert/remove
            bid_map = _levels_to_dict(ob.bids)
            ask_map = _levels_to_dict(ob.asks)

            side = _norm_side(ch.get("side"))
            price = _to_dec(ch.get("price", "0"))
            size  = _to_dec(ch.get("size", "0"))

            if side == "BID":
                if size == 0:
                    bid_map.pop(price, None)
                else:
                    bid_map[price] = size
            elif side == "ASK":
                if size == 0:
                    ask_map.pop(price, None)
                else:
                    ask_map[price] = size
            else:
                # Unknown side, ignore
                continue

            # Rebuild FULL sorted lists (no clamping)
            ob.bids = sorted(bid_map.items(), key=lambda x: x[0], reverse=True)
            ob.asks = sorted(ask_map.items(), key=lambda x: x[0])
            ob.timestamp = datetime.now()

            if self.on_orderbook_update:
                self.on_orderbook_update(ob)
        
    def _handle_orderbook_snapshot(self, data):
        asset_id = str(data.get("asset_id") or "")
        if not asset_id or asset_id not in self.subscribed_tokens:
            return

        # Build FULL lists of (Decimal price, Decimal size)
        bids = [(_to_dec(lvl["price"]), _to_dec(lvl["size"])) for lvl in data.get("bids", [])]
        asks = [(_to_dec(lvl["price"]), _to_dec(lvl["size"])) for lvl in data.get("asks", [])]

        # Sort full depth (bids high->low, asks low->high)
        bids.sort(key=lambda x: x[0], reverse=True)
        asks.sort(key=lambda x: x[0])

        # Create or update snapshot
        from orderbook_types import OrderbookSnapshot  # local import avoids cyclical import issues
        ob = self.orderbooks.get(asset_id)
        if ob is None:
            ob = OrderbookSnapshot(
                exchange="polymarket",
                market_id=asset_id,
                bids=bids,
                asks=asks,
                timestamp=datetime.now(),
                sequence=None,
            )
            self.orderbooks[asset_id] = ob
        else:
            ob.bids = bids
            ob.asks = asks
            ob.timestamp = datetime.now()

        if self.on_orderbook_update:
            self.on_orderbook_update(ob)
