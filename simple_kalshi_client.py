"""
Simplified Kalshi WebSocket client for maintaining orderbooks
"""
import ssl
import certifi
import asyncio
import json
import logging
from typing import Dict, Set, Optional, Callable, List
from decimal import Decimal
import websockets
from datetime import datetime

from orderbook_types import OrderbookSnapshot
from typing import Optional
import base64
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.backends import default_backend



logger = logging.getLogger(__name__)

API_KEY = "b79316c0-4978-41e3-b7ca-731969d6c052"
PRIVATE_KEY = '''-----BEGIN RSA PRIVATE KEY-----
MIIEpQIBAAKCAQEAwXo6kxPk7tFtJuSMIR3Vge2EgBi7A1qCbOHipLg47tjTXsh3
VL7eROdvf7X0iI9rHwG9HvWoNqStAi8hSeqdGl5ntMik3eYjOmnI3yfjDDb0dgPO
xJW0+xe10wfrCQ2SaoGBt10DC5kFP0QYAXBlPEZNAoWV4Gm95rF8Pj1k3iB1A1AL
5s0sQTtDUhPQ+lOOJarwpuHMzc8yonDrram5eBm6AlWySk6NG3tLGCkCffCuguQH
QZi7gWbTpSc2wzwOxH8VPyylT5Vl/BKRxGiPVaVt81o+3GYt9VbWIHyjjkXrXvRN
OvLy2gy8yLzDsSA0dbbg7/YtgC+dYYbdMvELcQIDAQABAoIBAQCkSggnEAOcD1Wi
avvauxyrwWZ754QV6utJTd5IhO5DUvbZS1yZJ6JR3Dw/s+A7fZ02rSFMgskd7WPD
sQWRYJma5IMnbiEhE+TiGyWo6JPRsXCQLdeL8pvFg3KwCc841r93lRTzARYu6Pcd
q9K+lhRAxGlsNMb50pCgriGUMEnQmz2P1j6iUuOcwJCNUH4CyaJawIxErDBn/wty
eTENuc0VFv02kR9kVf40q3/Np5OWooN5rEKs8NJxD7+QX8zAQ+YV9v2TLxsjXyQp
wJ78heZhjAWlgF0/SwpbuNUUP6rNCKPstsfBx38uFLyn9r8E9sZbJ+lvr2x3lkWQ
BHHocetJAoGBAP7e0uDWzyPez/dC1D8oLl9bp9RcQc3tHm292DsHnhBM2Q7fJs5i
5To087she8y/h3SOWDQZ/kGo6DiWzQoaGDB1cDRA0SI4C6Ios2i3exAmzBLr1gnd
Vxmm1nr98OoH5ZTENtvjAjGHTxkEFyx55oKP9TspqziSCHSfV02UrEIfAoGBAMJV
v6EjI/T5LOdJ4J2liyUlNg6ya9yFz9delxwYa6T6i6se/tZDJqosDH8FOagq7caE
elL6nbCR6JTtlV+jvIv3WvfM67nqKSK93etkxMfzgT9ZAQQBiFBmXu/FXs3A1oWO
jjS4Qy+cH4vq55lHJvKc9kL9/zyymHvkQ43Bc6BvAoGASGWTETrzbAUGnf3lvGr1
gTDP44qxRoVsd0/N9Dadt5OctJS+uTFuW7Je6XEBcY+WMo2ckHAxwQTxseFkLNJs
vJcfYDhpL4csBsv46m30Dwp2PYmwKu0sqKSzmAw6OsAzfqadzqgVH2yIE1sOGhwm
Vj/+MOgNMuyIalg4vFjW9ZECgYEAlGoubp7KwDVogL8gJuWdzeGMVk8XJxSetcmM
uC1CUH30Gt0SHIquRbpcVMmlzfPzIfBdB3BU69uS9+I2eRMwVOi09Zjv0k2t2tWM
XVDZJCeo5rtPlkKhW13DVXSzwYlrjBZiLosm7H5cbVwaQipf6VvMiz82JaHz6HJc
0S8T4ksCgYEAvhHCDDSXFUB6v5zYKByz5uUqOn5l5QzmS+IoO4N05g9JSa55a9w7
rWh/seB/TAkgZOgQqn48EC1RYkZOLcHADAqjoQUsFz5me/7hIR/wpE4LTRLfOzgS
eB/QkRQVL2AezdtOvcXAp2mGb9dgnw7AjnjsjHTG+IjEjYF38ClQjws=
-----END RSA PRIVATE KEY-----
'''

def load_rsa_private_key_from_pem(pem_text: str, password: Optional[str] = None) -> rsa.RSAPrivateKey:
    pem_bytes = pem_text.encode("utf-8")
    pwd_bytes = password.encode("utf-8") if password else None
    return serialization.load_pem_private_key(pem_bytes, password=pwd_bytes, backend=default_backend())

def sign_pss_text(private_key: rsa.RSAPrivateKey, text: str) -> str:
    message = text.encode("utf-8")
    signature = private_key.sign(
        message,
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.MAX_LENGTH,
        ),
        hashes.SHA256(),
    )
    return base64.b64encode(signature).decode("utf-8")


class SimpleKalshiClient:
    """
    Single-connection Kalshi WebSocket client that:
      - uses same public API as SimplePolymarketClient
      - stores full depth in memory
      - applies 'orderbook_delta' messages additively
    """

    def __init__(self,
                 api_key: Optional[str] = None,
                 on_orderbook_update: Optional[Callable[[OrderbookSnapshot], None]] = None):
        self.api_key = api_key or API_KEY
        self.ws = None
        self.ws_task: Optional[asyncio.Task] = None

        self.orderbooks: Dict[str, OrderbookSnapshot] = {}
        self.subscribed_tickers: Set[str] = set()
        self.on_orderbook_update = on_orderbook_update

        self.running = False
        self.ssl_context = ssl.create_default_context()
        self.ssl_context.load_verify_locations(cafile=certifi.where())

        self._next_id = 1  # message id counter if you want unique subscribe ids

    # ---------- Public API (same names as SimplePolymarketClient) ----------

    async def start(self):
        if self.running:
            logger.warning("Kalshi client already running")
            return
        self.running = True
        self.ws_task = asyncio.create_task(self._maintain_connection())
        logger.info("Kalshi client started")

    async def stop(self):
        self.running = False
        if self.ws_task:
            self.ws_task.cancel()
            try:
                await self.ws_task
            except asyncio.CancelledError:
                pass
            self.ws_task = None

        if self.ws:
            try:
                await self.ws.close()
            except Exception:
                pass
            self.ws = None

        logger.info("Kalshi client stopped")

    async def add_market(self, ticker: str):
        if ticker in self.subscribed_tickers:
            logger.info(f"Already tracking Kalshi ticker {ticker}")
            return
        self.subscribed_tickers.add(ticker)
        # Subscribe immediately if connected
        if self.ws:
            try:
                await self._subscribe(ticker)
            except Exception as e:
                logger.error(f"Subscribe failed for {ticker}: {e}")
        logger.info(f"Added Kalshi ticker {ticker}")

    async def remove_market(self, ticker: str):
        self.subscribed_tickers.discard(ticker)
        self.orderbooks.pop(ticker, None)
        # Kalshi WS doesn’t expose an unsubscribe; we just stop tracking locally.
        logger.info(f"Removed Kalshi ticker {ticker}")

    def get_orderbook(self, ticker: str) -> Optional[OrderbookSnapshot]:
        return self.orderbooks.get(ticker)

    def get_all_orderbooks(self) -> Dict[str, OrderbookSnapshot]:
        return dict(self.orderbooks)

    # ----------------------- Connection lifecycle -----------------------

    async def _maintain_connection(self):
        ws_url = "wss://api.elections.kalshi.com/trade-api/ws/v2"  # prod WS
        while self.running:
            try:
                # Build auth headers (Kalshi’s WS requires signed headers)
                now_ms = int(datetime.now().timestamp() * 1000)
                ts_str = str(now_ms)
                key = load_rsa_private_key_from_pem(PRIVATE_KEY)
                sig = sign_pss_text(key, ts_str + "GET" + "/trade-api/ws/v2")

                headers = {
                    "KALSHI-ACCESS-KEY": self.api_key,
                    "KALSHI-ACCESS-SIGNATURE": sig,
                    "KALSHI-ACCESS-TIMESTAMP": ts_str,
                }

                async with websockets.connect(ws_url, additional_headers=headers, ssl=self.ssl_context) as ws:
                    self.ws = ws
                    logger.info("Connected to Kalshi WebSocket")

                    # Subscribe to current set
                    for t in list(self.subscribed_tickers):
                        await self._subscribe(t)

                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        try:
                            await self._process_message(msg)
                        except Exception as e:
                            logger.error(f"Error processing Kalshi message: {e}")

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in Kalshi connection: {e}")
                await asyncio.sleep(5)
            finally:
                self.ws = None

    # ----------------------------- Subscribe -----------------------------

    async def _subscribe(self, ticker: Optional[str] = None):
        """
        Match Polymarket’s naming. For Kalshi, subscribe per-ticker.
        """
        if not self.ws or not ticker:
            return

        self._next_id += 1
        subscribe_msg = {
            "id": self._next_id,
            "cmd": "subscribe",
            "params": {
                "channels": ["orderbook_delta"],   # stream deltas + you’ll receive a snapshot first
                "market_tickers": [ticker],
            },
        }
        await self.ws.send(json.dumps(subscribe_msg))
        logger.info(f"Subscribed to Kalshi ticker {ticker}")

    # -------------------------- Message handling -------------------------

    async def _process_message(self, data: dict):
        """
        Kalshi format you showed:
          {"type":"subscribed", "id":1, "msg": {...}}
          {"type":"orderbook_snapshot", "sid":1, "seq":1, "msg": {...}}
          {"type":"orderbook_delta", "sid":1, "seq":2, "msg": {...}}
        """
        mtype = data.get("type")

        if mtype == "subscribed":
            logger.info(f"Successfully subscribed: {data}")
            return

        if mtype == "orderbook_snapshot":
            self._handle_orderbook_snapshot(data.get("msg", {}))
            return

        if mtype == "orderbook_delta":
            self._handle_orderbook_delta(data.get("msg", {}))
            return

        # ignore other types silently

    # ---------------------- Snapshot / Delta helpers ---------------------

    def _handle_orderbook_snapshot(self, snap: dict):
        """
        snap example (from your log):
        {
          'market_ticker': 'KXWLEADER-25-XJIN',
          'yes': [[1,35763], ...],  # prices in CENTS
          'no':  [[1,6190], ...]
        }
        """
        ticker = snap.get("market_ticker")
        if not ticker:
            return

        yes_bids_cents = snap.get("yes", [])
        no_bids_cents  = snap.get("no", [])

        # Convert YES bids cents->Decimal dollars
        yes_bids = [(Decimal(p) / 100, Decimal(s)) for p, s in yes_bids_cents]

        # Convert NO bids to YES asks (YES ask = 1 - NO_bid_price_dollars)
        yes_asks = []
        for p_cents, size in no_bids_cents:
            ask_price = Decimal(100 - p_cents) / 100
            yes_asks.append((ask_price, Decimal(size)))

        # Sort full depth
        yes_bids.sort(key=lambda x: x[0], reverse=True)
        yes_asks.sort(key=lambda x: x[0])

        ob = OrderbookSnapshot(
            exchange="kalshi",
            market_id=ticker,
            bids=yes_bids,
            asks=yes_asks,
            timestamp=datetime.now(),
        )
        self.orderbooks[ticker] = ob
        if self.on_orderbook_update:
            self.on_orderbook_update(ob)

    def _handle_orderbook_delta(self, delta: dict):
        """
        delta example (from your log):
        {
          'market_ticker': 'KXWLEADER-25-XJIN',
          'side': 'no'|'yes',
          'price': 4,
          'delta': -198,   # additive change (not absolute size)
          'price_dollars': '0.0400'
        }
        """
        ticker = delta.get("market_ticker")
        if not ticker or ticker not in self.orderbooks:
            return

        side = (delta.get("side") or "").lower()
        price_cents = delta.get("price")
        d = delta.get("delta")
        if price_cents is None or d is None:
            return

        change = Decimal(d)
        price_yes = Decimal(price_cents) / 100  # YES price in dollars

        ob = self.orderbooks[ticker]
        bid_map = {p: s for p, s in ob.bids}
        ask_map = {p: s for p, s in ob.asks}

        if side == "yes":
            # YES deltas update YES bids at price_yes
            new_size = (bid_map.get(price_yes, Decimal(0)) + change)
            if new_size <= 0:
                bid_map.pop(price_yes, None)
            else:
                bid_map[price_yes] = new_size
        elif side == "no":
            # NO deltas map to YES asks at (1 - NO_price)
            ask_price = Decimal(1) - price_yes
            new_size = (ask_map.get(ask_price, Decimal(0)) + change)
            if new_size <= 0:
                ask_map.pop(ask_price, None)
            else:
                ask_map[ask_price] = new_size
        else:
            return  # unknown side

        # Rebuild sorted lists (full depth)
        ob.bids = sorted(bid_map.items(), key=lambda x: x[0], reverse=True)
        ob.asks = sorted(ask_map.items(), key=lambda x: x[0])
        ob.timestamp = datetime.now()

        if self.on_orderbook_update:
            self.on_orderbook_update(ob)
