from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import logging
import asyncio
import random
import json
from datetime import datetime
from typing import List

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)

app = FastAPI(
    title="DataFlow Insight API", 
    version="1.0.0",
    description="Machine Learning API for delivery delay prediction and real-time streaming"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Data generation configuration
MARKETS = ["Africa", "Europe", "LATAM", "Pacific Asia", "USCA"]
ORDER_REGIONS = ["Central America", "Caribbean", "South America", "Central Asia", 
                 "Southeast Asia", "East Asia", "Western Europe", "Northern Europe",
                 "Southern Europe", "Eastern Europe", "Sub-Saharan Africa", "North Africa",
                 "Western US", "Eastern US", "Central US", "Southern US", "Canada"]
ORDER_COUNTRIES = ["Mexico", "Costa Rica", "El Salvador", "Guatemala", "Honduras",
                   "Panama", "Dominican Republic", "Haiti", "Puerto Rico",
                   "Colombia", "Venezuela", "Brazil", "Argentina", "Chile", "Peru",
                   "Kazakhstan", "Uzbekistan", "Vietnam", "Thailand", "Indonesia",
                   "Philippines", "China", "Japan", "South Korea", "India",
                   "Germany", "France", "United Kingdom", "Italy", "Spain",
                   "Poland", "Netherlands", "Belgium", "Czech Republic", "Romania",
                   "Nigeria", "South Africa", "Kenya", "Egypt", "Ghana",
                   "United States", "Canada"]
SHIPPING_MODES = ["Standard Class", "Second Class", "First Class", "Same Day"]

# Active WebSocket connections
active_connections: List[WebSocket] = []

def generate_random_order():
    """Generate a random order similar to the DataCo dataset"""
    return {
        "timestamp": datetime.now().isoformat(),
        "order_id": f"ORD-{random.randint(10000, 99999)}",
        "Market": random.choice(MARKETS),
        "Order Region": random.choice(ORDER_REGIONS),
        "Order Country": random.choice(ORDER_COUNTRIES),
        "Shipping Mode": random.choice(SHIPPING_MODES),
        "Days for shipment (scheduled)": float(random.randint(2, 7)),
        "Latitude": round(random.uniform(-60.0, 70.0), 6),
        "Longitude": round(random.uniform(-180.0, 180.0), 6)
    }

@app.get("/")
def root():
    return {
        "message": "DataFlow Insight API is running!",
        "docs": "/docs",
        "health": "/health",
        "streaming": "/ws/stream"
    }

@app.get("/health")
def health():
    return {
        "status": "healthy", 
        "service": "DataFlow Insight API",
        "active_connections": len(active_connections)
    }

@app.get("/api/generate-data/{count}")
def generate_data(count: int = 10):
    """Generate random data samples for testing"""
    if count > 1000:
        return {"error": "Maximum 1000 samples allowed"}
    
    data = [generate_random_order() for _ in range(count)]
    return {
        "count": len(data),
        "data": data
    }

@app.websocket("/ws/stream")
async def websocket_stream(websocket: WebSocket):
    """WebSocket endpoint for real-time data streaming"""
    await websocket.accept()
    active_connections.append(websocket)
    logger.info(f"New WebSocket connection. Total connections: {len(active_connections)}")
    
    try:
        # Send initial connection confirmation
        await websocket.send_json({
            "type": "connection",
            "message": "Connected to DataFlow Insight streaming",
            "timestamp": datetime.now().isoformat()
        })
        
        # Continuous data streaming
        while True:
            # Generate random order data
            order_data = generate_random_order()
            
            # Send data through WebSocket
            await websocket.send_json({
                "type": "order",
                "data": order_data
            })
            
            logger.debug(f"Sent order: {order_data['order_id']}")
            
            # Wait before sending next order (simulate real-time flow)
            # Adjust interval: 0.5s = 2 orders/sec, 1s = 1 order/sec
            await asyncio.sleep(1)
            
    except WebSocketDisconnect:
        active_connections.remove(websocket)
        logger.info(f"WebSocket disconnected. Remaining connections: {len(active_connections)}")
    except Exception as e:
        logger.error(f"WebSocket error: {str(e)}")
        if websocket in active_connections:
            active_connections.remove(websocket)