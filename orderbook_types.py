# pip install sortedcontainers
from sortedcontainers import SortedDict
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional, Tuple, List


@dataclass
class Orderbook:
    """
    Orderbook that stores prices as integer ticks.
    1 dollar = 10_000 ticks  → 0.5$ = 5_000
    """
    exchange: str
    market_id: str
    bids: SortedDict = field(default_factory=SortedDict, init=False, repr=False)  # ascending by int price
    asks: SortedDict = field(default_factory=SortedDict, init=False, repr=False)
    timestamp: datetime = field(default_factory=datetime.now)
    sequence: Optional[int] = None

    SCALE: int = 10_000  # 1 dollar = 10_000 ticks

    # --- update methods ---
    def handle_bid_order(self, price_ticks: int, size: float):
        """Insert/update/remove a bid level (price in ticks)."""
        if size == 0:
            self.bids.pop(price_ticks, None)
        else:
            self.bids[price_ticks] = size
        self.timestamp = datetime.now()

    def handle_ask_order(self, price_ticks: int, size: float):
        """Insert/update/remove an ask level (price in ticks)."""
        if size == 0:
            self.asks.pop(price_ticks, None)
        else:
            self.asks[price_ticks] = size
        self.timestamp = datetime.now()

    # --- queries ---
    def get_best_bid(self) -> Optional[Tuple[float, float]]:
        """Return best bid in dollars and size."""
        if not self.bids:
            return None
        p, s = self.bids.peekitem(-1)
        return p / self.SCALE, s

    def get_best_ask(self) -> Optional[Tuple[float, float]]:
        """Return best ask in dollars and size."""
        if not self.asks:
            return None
        p, s = self.asks.peekitem(0)
        return p / self.SCALE, s

    def top_n(self, n: int = 3) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]]]:
        """Return top-n bids (high→low) and asks (low→high) in dollars."""
        bids = [(p / self.SCALE, s) for p, s in list(self.bids.items())[-n:]][::-1]
        asks = [(p / self.SCALE, s) for p, s in list(self.asks.items())[:n]]
        return bids, asks
