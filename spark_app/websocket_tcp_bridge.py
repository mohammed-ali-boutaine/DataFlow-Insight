import asyncio
import websockets
import socket
import json
import logging
from datetime import datetime

# Configuration
WEBSOCKET_URL = "ws://fastapi:8000/ws/stream"  # FastAPI WebSocket endpoint
TCP_HOST = "0.0.0.0"  # Listen on all interfaces
TCP_PORT = 9999  # Port for Spark to connect

# Logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class WebSocketTCPBridge:
    """Bridge between WebSocket and TCP for streaming data"""
    
    def __init__(self, ws_url, tcp_host, tcp_port):
        self.ws_url = ws_url
        self.tcp_host = tcp_host
        self.tcp_port = tcp_port
        self.tcp_clients = []
        self.message_count = 0
        
    async def handle_tcp_client(self, reader, writer):
        """Handle incoming TCP client connections"""
        addr = writer.get_extra_info('peername')
        logger.info(f"TCP client connected from {addr}")
        self.tcp_clients.append(writer)
        
        try:
            # Keep connection alive
            while True:
                await asyncio.sleep(1)
        except Exception as e:
            logger.error(f"TCP client error: {e}")
        finally:
            if writer in self.tcp_clients:
                self.tcp_clients.remove(writer)
            writer.close()
            await writer.wait_closed()
            logger.info(f"TCP client disconnected from {addr}")
    
    async def broadcast_to_tcp(self, message):
        """Broadcast message to all connected TCP clients"""
        if not self.tcp_clients:
            return
        
        # Convert message to bytes with newline delimiter
        data = (json.dumps(message) + "\n").encode('utf-8')
        
        disconnected = []
        for writer in self.tcp_clients:
            try:
                writer.write(data)
                await writer.drain()
            except Exception as e:
                logger.error(f"Error sending to TCP client: {e}")
                disconnected.append(writer)
        
        # Remove disconnected clients
        for writer in disconnected:
            if writer in self.tcp_clients:
                self.tcp_clients.remove(writer)
                writer.close()
    
    async def websocket_receiver(self):
        """Receive data from WebSocket and forward to TCP"""
        retry_delay = 5
        
        while True:
            try:
                logger.info(f"Connecting to WebSocket: {self.ws_url}")
                async with websockets.connect(self.ws_url) as websocket:
                    logger.info("✓ Connected to WebSocket successfully!")
                    
                    async for message in websocket:
                        try:
                            data = json.loads(message)
                            
                            # Only forward order data (not connection messages)
                            if data.get("type") == "order":
                                self.message_count += 1
                                
                                # Add bridge metadata
                                data["bridge_timestamp"] = datetime.now().isoformat()
                                data["message_id"] = self.message_count
                                
                                # Broadcast to TCP clients
                                await self.broadcast_to_tcp(data)
                                
                                if self.message_count % 10 == 0:
                                    logger.info(f"Forwarded {self.message_count} messages | "
                                              f"TCP clients: {len(self.tcp_clients)}")
                        
                        except json.JSONDecodeError as e:
                            logger.error(f"Invalid JSON received: {e}")
                        except Exception as e:
                            logger.error(f"Error processing message: {e}")
                            
            except websockets.exceptions.WebSocketException as e:
                logger.error(f"WebSocket error: {e}")
            except Exception as e:
                logger.error(f"Unexpected error: {e}")
            
            logger.info(f"Reconnecting in {retry_delay} seconds...")
            await asyncio.sleep(retry_delay)
    
    async def start_tcp_server(self):
        """Start TCP server for Spark to connect"""
        server = await asyncio.start_server(
            self.handle_tcp_client,
            self.tcp_host,
            self.tcp_port
        )
        
        addr = server.sockets[0].getsockname()
        logger.info(f"✓ TCP server listening on {addr[0]}:{addr[1]}")
        
        async with server:
            await server.serve_forever()
    
    async def run(self):
        """Run both WebSocket receiver and TCP server"""
        logger.info("=" * 80)
        logger.info("WEBSOCKET TO TCP BRIDGE STARTING")
        logger.info("=" * 80)
        logger.info(f"WebSocket Source: {self.ws_url}")
        logger.info(f"TCP Destination: {self.tcp_host}:{self.tcp_port}")
        logger.info("=" * 80)
        
        # Run both servers concurrently
        await asyncio.gather(
            self.websocket_receiver(),
            self.start_tcp_server()
        )


async def main():
    """Main entry point"""
    bridge = WebSocketTCPBridge(WEBSOCKET_URL, TCP_HOST, TCP_PORT)
    await bridge.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("\nBridge stopped by user")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
