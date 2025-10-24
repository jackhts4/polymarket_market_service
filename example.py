"""
Example usage of the orderbook service
"""
import asyncio
import logging
import aiohttp
from decimal import Decimal

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def test_orderbook_service():
    """Test the orderbook service via HTTP API"""
    
    base_url = "http://localhost:8000"
    
    async with aiohttp.ClientSession() as session:
        # Check health
        async with session.get(f"{base_url}/health") as resp:
            health = await resp.json()
            logger.info(f"Health check: {health}")
            
        # Get stats
        async with session.get(f"{base_url}/stats") as resp:
            stats = await resp.json()
            logger.info(f"Service stats: {stats}")
            
        # Add a market pair
        market_data = {
            "poly_token": "140373",
            "kalshi_ticker": "KXBTCD-25JAN01"
        }
        
        async with session.post(f"{base_url}/markets/add", json=market_data) as resp:
            result = await resp.json()
            logger.info(f"Add market result: {result}")
            
        # Wait for orderbooks to populate
        logger.info("Waiting for orderbooks to populate...")
        await asyncio.sleep(5)
        
        # Get orderbook
        async with session.get(f"{base_url}/orderbook/{market_data['poly_token']}") as resp:
            if resp.status == 200:
                orderbook = await resp.json()
                logger.info(f"Orderbook data: {orderbook}")
            else:
                logger.error(f"Failed to get orderbook: {resp.status}")
                
        # Check arbitrage opportunities
        async with session.get(f"{base_url}/arbitrage?min_spread_pct=0.1") as resp:
            arb_data = await resp.json()
            logger.info(f"Arbitrage opportunities: {arb_data}")
            
            if arb_data["opportunities"]:
                for opp in arb_data["opportunities"]:
                    logger.info(
                        f"  Opportunity: {opp['direction']} - "
                        f"Buy at ${opp['buy_price']:.3f}, "
                        f"Sell at ${opp['sell_price']:.3f} "
                        f"({opp['spread_pct']:.2f}% spread)"
                    )


async def test_direct_clients():
    """Test the WebSocket clients directly"""
    from orderbook_service import OrderbookService
    
    # Create service with callback
    def on_update(exchange: str, snapshot):
        best_bid = snapshot.get_best_bid()
        best_ask = snapshot.get_best_ask()
        
        if best_bid and best_ask:
            logger.info(
                f"[{exchange}] {snapshot.market_id}: "
                f"Bid ${best_bid[0]:.3f} ({best_bid[1]:.0f}) | "
                f"Ask ${best_ask[0]:.3f} ({best_ask[1]:.0f}) | "
                f"Spread ${snapshot.get_spread():.3f}"
            )
    
    service = OrderbookService(on_orderbook_update=on_update)
    
    # Start service
    await service.start()
    
    # Add market pairs
    # Replace these with actual market IDs
    market_pairs = [
        ("140373", "KXBTCD-25JAN01"),  # Example
    ]
    
    for poly_token, kalshi_ticker in market_pairs:
        await service.add_market_pair(poly_token, kalshi_ticker)
        
    # Monitor for a while
    try:
        logger.info("Monitoring orderbooks... Press Ctrl+C to stop")
        
        while True:
            await asyncio.sleep(10)
            
            # Print stats
            stats = service.get_market_stats()
            logger.info(f"Stats: {stats}")
            
            # Check arbitrage
            opportunities = service.get_arbitrage_opportunities(min_spread_pct=0.1)
            if opportunities:
                logger.info(f"Found {len(opportunities)} arbitrage opportunities")
                
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        
    # Stop service
    await service.stop()


async def main():
    """Main function"""
    
    # You can either test via HTTP API or direct clients
    
    # Option 1: Test via HTTP API (requires running api_server.py separately)
    # await test_orderbook_service()
    
    # Option 2: Test direct WebSocket clients
    await test_direct_clients()


if __name__ == "__main__":
    asyncio.run(main())