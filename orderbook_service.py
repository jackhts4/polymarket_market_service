"""
Main orderbook service that maintains in-memory orderbooks for both Polymarket and Kalshi
"""
import asyncio
import logging
from typing import Dict, Optional, Tuple, List, Callable
from datetime import datetime
from decimal import Decimal

from orderbook_types import OrderbookSnapshot
from polymarket_wss_client import SimplePolymarketClient
from simple_kalshi_client import SimpleKalshiClient

logger = logging.getLogger(__name__)


class OrderbookService:
    """
    Service that maintains in-memory orderbooks for multiple exchanges
    """
    
    def __init__(self, 
                 kalshi_api_key: Optional[str] = None,
                 on_orderbook_update: Optional[Callable[[str, OrderbookSnapshot], None]] = None):
        """
        Initialize the orderbook service.
        
        Args:
            kalshi_api_key: API key for Kalshi (optional for public data)
            on_orderbook_update: Callback when any orderbook updates (exchange, snapshot)
        """
        # Initialize exchange clients
        self.polymarket_client = SimplePolymarketClient(
            on_orderbook_update=self._handle_polymarket_update
        )
        self.kalshi_client = SimpleKalshiClient(
            api_key=kalshi_api_key,
            on_orderbook_update=self._handle_kalshi_update
        )
        
        # Store all orderbooks
        self.orderbooks: Dict[str, Dict[str, OrderbookSnapshot]] = {
            "polymarket": {},
            "kalshi": {}
        }
        
        # Event mapping (maps polymarket token_id <-> kalshi ticker)
        self.event_mappings: Dict[str, str] = {}  # poly_token -> kalshi_ticker
        self.reverse_mappings: Dict[str, str] = {}  # kalshi_ticker -> poly_token
        
        # Callback
        self.on_orderbook_update = on_orderbook_update
        
        # Service state
        self.running = False
        
    async def start(self):
        """Start the orderbook service"""
        if self.running:
            logger.warning("Service already running")
            return
            
        self.running = True
        
        # Start both clients
        await self.polymarket_client.start()
        await self.kalshi_client.start()
        
        logger.info("Orderbook service started")
        
    async def stop(self):
        """Stop the orderbook service"""
        self.running = False
        
        # Stop both clients
        await self.polymarket_client.stop()
        await self.kalshi_client.stop()
        
        logger.info("Orderbook service stopped")
        
    def add_event_mapping(self, poly_token: str, kalshi_ticker: str):
        """Add a mapping between Polymarket token and Kalshi ticker"""
        self.event_mappings[poly_token] = kalshi_ticker
        self.reverse_mappings[kalshi_ticker] = poly_token
        logger.info(f"Added event mapping: {poly_token} <-> {kalshi_ticker}")
        
    async def add_market_pair(self, poly_token: str, kalshi_ticker: str):
        """Add a market pair to track"""
        # Add mapping
        self.add_event_mapping(poly_token, kalshi_ticker)
        
        # Subscribe to both markets
        await self.polymarket_client.add_market(poly_token)
        await self.kalshi_client.add_market(kalshi_ticker)
        
        logger.info(f"Added market pair: Poly {poly_token} <-> Kalshi {kalshi_ticker}")
        
    async def remove_market_pair(self, poly_token: str):
        """Remove a market pair"""
        kalshi_ticker = self.event_mappings.get(poly_token)
        
        if kalshi_ticker:
            await self.kalshi_client.remove_market(kalshi_ticker)
            del self.reverse_mappings[kalshi_ticker]
            
        await self.polymarket_client.remove_market(poly_token)
        
        if poly_token in self.event_mappings:
            del self.event_mappings[poly_token]
            
        logger.info(f"Removed market pair for Poly token {poly_token}")
        
    def get_orderbook_pair(self, poly_token: str) -> Optional[Tuple[OrderbookSnapshot, OrderbookSnapshot]]:
        """
        Get orderbook pair for a given Polymarket token.
        
        Returns:
            Tuple of (polymarket_orderbook, kalshi_orderbook) or None
        """
        kalshi_ticker = self.event_mappings.get(poly_token)
        if not kalshi_ticker:
            return None
            
        poly_book = self.orderbooks["polymarket"].get(poly_token)
        kalshi_book = self.orderbooks["kalshi"].get(kalshi_ticker)
        
        if poly_book and kalshi_book:
            return (poly_book, kalshi_book)
        return None
        
    def get_all_orderbook_pairs(self) -> Dict[str, Tuple[OrderbookSnapshot, OrderbookSnapshot]]:
        """Get all orderbook pairs"""
        pairs = {}
        
        for poly_token, kalshi_ticker in self.event_mappings.items():
            poly_book = self.orderbooks["polymarket"].get(poly_token)
            kalshi_book = self.orderbooks["kalshi"].get(kalshi_ticker)
            
            if poly_book and kalshi_book:
                pairs[poly_token] = (poly_book, kalshi_book)
                
        return pairs
        
    def get_arbitrage_opportunities(self, min_spread_pct: float = 0.5) -> List[Dict]:
        """
        Find potential arbitrage opportunities between exchanges.
        
        Args:
            min_spread_pct: Minimum spread percentage to consider
            
        Returns:
            List of opportunities with details
        """
        opportunities = []
        
        for poly_token, (poly_book, kalshi_book) in self.get_all_orderbook_pairs().items():
            # Get best prices from both exchanges
            poly_bid = poly_book.get_best_bid()
            poly_ask = poly_book.get_best_ask()
            kalshi_bid = kalshi_book.get_best_bid()
            kalshi_ask = kalshi_book.get_best_ask()
            
            if not all([poly_bid, poly_ask, kalshi_bid, kalshi_ask]):
                continue
                
            # Check for arbitrage: can we buy on one exchange and sell on another?
            # Buy on Poly, sell on Kalshi
            if poly_ask[0] < kalshi_bid[0]:
                spread = kalshi_bid[0] - poly_ask[0]
                spread_pct = (spread / poly_ask[0]) * 100
                
                if spread_pct >= min_spread_pct:
                    opportunities.append({
                        "poly_token": poly_token,
                        "kalshi_ticker": self.event_mappings[poly_token],
                        "direction": "buy_poly_sell_kalshi",
                        "buy_price": float(poly_ask[0]),
                        "sell_price": float(kalshi_bid[0]),
                        "spread": float(spread),
                        "spread_pct": float(spread_pct),
                        "max_size": float(min(poly_ask[1], kalshi_bid[1])),
                        "timestamp": datetime.now()
                    })
                    
            # Buy on Kalshi, sell on Poly
            if kalshi_ask[0] < poly_bid[0]:
                spread = poly_bid[0] - kalshi_ask[0]
                spread_pct = (spread / kalshi_ask[0]) * 100
                
                if spread_pct >= min_spread_pct:
                    opportunities.append({
                        "poly_token": poly_token,
                        "kalshi_ticker": self.event_mappings[poly_token],
                        "direction": "buy_kalshi_sell_poly",
                        "buy_price": float(kalshi_ask[0]),
                        "sell_price": float(poly_bid[0]),
                        "spread": float(spread),
                        "spread_pct": float(spread_pct),
                        "max_size": float(min(kalshi_ask[1], poly_bid[1])),
                        "timestamp": datetime.now()
                    })
                    
        return sorted(opportunities, key=lambda x: x["spread_pct"], reverse=True)
        
    def get_market_stats(self) -> Dict:
        """Get statistics about tracked markets"""
        stats = {
            "polymarket_markets": len(self.orderbooks["polymarket"]),
            "kalshi_markets": len(self.orderbooks["kalshi"]),
            "mapped_pairs": len(self.event_mappings),
            "active_orderbooks": {
                "polymarket": sum(1 for ob in self.orderbooks["polymarket"].values() if ob.get_best_bid() and ob.get_best_ask()),
                "kalshi": sum(1 for ob in self.orderbooks["kalshi"].values() if ob.get_best_bid() and ob.get_best_ask())
            }
        }
        return stats
        
    def _handle_polymarket_update(self, snapshot: OrderbookSnapshot):
        """Handle Polymarket orderbook update"""
        self.orderbooks["polymarket"][snapshot.market_id] = snapshot
        
        # If this market has a pair, notify
        if snapshot.market_id in self.event_mappings:
            if self.on_orderbook_update:
                self.on_orderbook_update("polymarket", snapshot)
                
    def _handle_kalshi_update(self, snapshot: OrderbookSnapshot):
        """Handle Kalshi orderbook update"""
        self.orderbooks["kalshi"][snapshot.market_id] = snapshot
        
        # If this market has a pair, notify
        if snapshot.market_id in self.reverse_mappings:
            if self.on_orderbook_update:
                self.on_orderbook_update("kalshi", snapshot)


async def main():
    """Example usage"""
    logging.basicConfig(level=logging.INFO)
    
    # Create service
    service = OrderbookService(
        on_orderbook_update=lambda exchange, snapshot: logger.info(
            f"[{exchange}] {snapshot.market_id}: "
            f"Bid {snapshot.get_best_bid()[0]:.3f} / "
            f"Ask {snapshot.get_best_ask()[0]:.3f}"
        )
    )
    
    # Start service
    await service.start()
    
    # Add some example market pairs
    # Replace with real IDs
    market_pairs = [
        ("84852148407996649928365892303985087984401776255778639890018658936714862865874", "KXWLEADER-25-XJIN"),  # Example: BTC price market
        # Add more pairs here
    ]
    
    for poly_token, kalshi_ticker in market_pairs:
        await service.add_market_pair(poly_token, kalshi_ticker)
        
    # Monitor for arbitrage
    try:
        while True:
            await asyncio.sleep(10)
            
            # Check stats
            stats = service.get_market_stats()
            logger.info(f"Market stats: {stats}")
                                
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        
    # Stop service
    await service.stop()


if __name__ == "__main__":
    asyncio.run(main())