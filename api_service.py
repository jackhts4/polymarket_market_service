"""
HTTP API server for the orderbook service
"""
from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from typing import List, Dict, Optional, Tuple
from datetime import datetime
import asyncio
import logging

from orderbook_service import OrderbookService
from orderbook_types import OrderbookSnapshot

logger = logging.getLogger(__name__)

# Initialize FastAPI app
app = FastAPI(title="Cross-Exchange Orderbook Service")

# Global orderbook service instance
orderbook_service: Optional[OrderbookService] = None


class MarketPair(BaseModel):
    """Request model for adding market pair"""
    poly_token: str
    kalshi_ticker: str


class OrderbookResponse(BaseModel):
    """Response model for orderbook data"""
    exchange: str
    market_id: str
    best_bid: Optional[Tuple[float, float]]
    best_ask: Optional[Tuple[float, float]]
    mid_price: Optional[float]
    spread: Optional[float]
    timestamp: datetime
    
    @classmethod
    def from_snapshot(cls, snapshot: OrderbookSnapshot):
        best_bid = snapshot.get_best_bid()
        best_ask = snapshot.get_best_ask()
        
        return cls(
            exchange=snapshot.exchange,
            market_id=snapshot.market_id,
            best_bid=(float(best_bid[0]), float(best_bid[1])) if best_bid else None,
            best_ask=(float(best_ask[0]), float(best_ask[1])) if best_ask else None,
            mid_price=float(snapshot.get_mid_price()) if snapshot.get_mid_price() else None,
            spread=float(snapshot.get_spread()) if snapshot.get_spread() else None,
            timestamp=snapshot.timestamp
        )


class OrderbookPairResponse(BaseModel):
    """Response model for orderbook pair"""
    poly_token: str
    kalshi_ticker: str
    polymarket: OrderbookResponse
    kalshi: OrderbookResponse


@app.on_event("startup")
async def startup_event():
    """Initialize orderbook service on startup"""
    global orderbook_service
    
    # Configure logging
    logging.basicConfig(level=logging.INFO)
    
    # Create orderbook service
    orderbook_service = OrderbookService(
        on_orderbook_update=lambda exchange, snapshot: logger.info(
            f"[{exchange}] Orderbook updated: {snapshot.market_id}"
        )
    )
    
    # Start service
    await orderbook_service.start()
    logger.info("Orderbook service started via HTTP API")


@app.on_event("shutdown")
async def shutdown_event():
    """Cleanup on shutdown"""
    if orderbook_service:
        await orderbook_service.stop()
    logger.info("Orderbook service stopped")


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "timestamp": datetime.now()}


@app.get("/stats")
async def get_stats():
    """Get service statistics"""
    if not orderbook_service:
        raise HTTPException(status_code=503, detail="Service not initialized")
        
    return orderbook_service.get_market_stats()


@app.post("/markets/add")
async def add_market_pair(market_pair: MarketPair):
    """Add a market pair to track"""
    if not orderbook_service:
        raise HTTPException(status_code=503, detail="Service not initialized")
        
    try:
        await orderbook_service.add_market_pair(
            market_pair.poly_token,
            market_pair.kalshi_ticker
        )
        return {
            "status": "success",
            "message": f"Added market pair {market_pair.poly_token} <-> {market_pair.kalshi_ticker}"
        }
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.delete("/markets/{poly_token}")
async def remove_market_pair(poly_token: str):
    """Remove a market pair"""
    if not orderbook_service:
        raise HTTPException(status_code=503, detail="Service not initialized")
        
    try:
        await orderbook_service.remove_market_pair(poly_token)
        return {"status": "success", "message": f"Removed market pair for {poly_token}"}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/markets")
async def get_all_markets():
    """Get all tracked market pairs"""
    if not orderbook_service:
        raise HTTPException(status_code=503, detail="Service not initialized")
        
    return {
        "market_pairs": [
            {
                "poly_token": poly,
                "kalshi_ticker": kalshi
            }
            for poly, kalshi in orderbook_service.event_mappings.items()
        ]
    }


@app.get("/orderbook/{poly_token}", response_model=OrderbookPairResponse)
async def get_orderbook_pair(poly_token: str):
    """Get orderbook pair for a specific market"""
    if not orderbook_service:
        raise HTTPException(status_code=503, detail="Service not initialized")
        
    pair = orderbook_service.get_orderbook_pair(poly_token)
    if not pair:
        raise HTTPException(status_code=404, detail="Market pair not found")
        
    poly_book, kalshi_book = pair
    kalshi_ticker = orderbook_service.event_mappings.get(poly_token, "")
    
    return OrderbookPairResponse(
        poly_token=poly_token,
        kalshi_ticker=kalshi_ticker,
        polymarket=OrderbookResponse.from_snapshot(poly_book),
        kalshi=OrderbookResponse.from_snapshot(kalshi_book)
    )


@app.get("/orderbooks")
async def get_all_orderbooks():
    """Get all orderbook pairs"""
    if not orderbook_service:
        raise HTTPException(status_code=503, detail="Service not initialized")
        
    pairs = orderbook_service.get_all_orderbook_pairs()
    
    result = []
    for poly_token, (poly_book, kalshi_book) in pairs.items():
        kalshi_ticker = orderbook_service.event_mappings.get(poly_token, "")
        result.append({
            "poly_token": poly_token,
            "kalshi_ticker": kalshi_ticker,
            "polymarket": OrderbookResponse.from_snapshot(poly_book).dict(),
            "kalshi": OrderbookResponse.from_snapshot(kalshi_book).dict()
        })
        
    return {"orderbook_pairs": result}


@app.get("/arbitrage")
async def get_arbitrage_opportunities(min_spread_pct: float = 0.5):
    """Get current arbitrage opportunities"""
    if not orderbook_service:
        raise HTTPException(status_code=503, detail="Service not initialized")
        
    opportunities = orderbook_service.get_arbitrage_opportunities(min_spread_pct)
    
    return {
        "opportunities": opportunities,
        "count": len(opportunities),
        "min_spread_pct": min_spread_pct
    }


@app.post("/subscribe")
async def subscribe_to_updates(poly_token: str, webhook_url: str):
    """Subscribe to orderbook updates via webhook (placeholder)"""
    # This is a placeholder for webhook functionality
    # In production, you'd implement actual webhook notifications
    return {
        "status": "not_implemented",
        "message": "Webhook subscriptions not yet implemented"
    }


# Example market pairs for testing
EXAMPLE_MARKET_PAIRS = [
    {
        "poly_token": "140373",
        "kalshi_ticker": "KXBTCD-25JAN01",
        "description": "Example BTC market"
    }
]


@app.get("/examples")
async def get_example_markets():
    """Get example market pairs for testing"""
    return {"example_markets": EXAMPLE_MARKET_PAIRS}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)