import asyncio
import uvicorn
import json
import sys
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import PlainTextResponse
import time
from state_machine import RaftNode
from grpc_server import serve_grpc

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global variables to hold the node and active websocket connections
node = None
active_connections = []

async def broadcast_event(event_data: dict):
    """Callback passed to RaftNode to broadcast events to all connected websockets."""
    disconnected = []
    for connection in active_connections:
        try:
            await connection.send_json({"type": "event", "data": event_data})
        except Exception:
            disconnected.append(connection)
    
    for conn in disconnected:
        if conn in active_connections:
            active_connections.remove(conn)

async def broadcast_status():
    """Helper to push the current status immediately to all connected clients."""
    if not node: return
    status = {
        "port": node.port,
        "state": node.state,
        "term": node.current_term,
        "voted_for": node.voted_for,
        "commit_index": node.commit_index,
        "last_applied": node.last_applied,
        "is_alive": node.is_alive,
        "peers": node.peers,
        "log": node.log
    }
    disconnected = []
    for connection in active_connections:
        try:
            await connection.send_json({"type": "status", "data": status})
        except Exception:
            disconnected.append(connection)
    
    for conn in disconnected:
        if conn in active_connections:
            active_connections.remove(conn)

@app.get("/", response_class=PlainTextResponse)
async def get_logs():
    if not node:
        return "Node not initialized"
    
    if not node.log:
        return "No log entries."
    
    text_lines = [f"--- Node {node.port} Logs ---"]
    for i, entry in enumerate(node.log):
        text_lines.append(f"[{i}] Term: {entry.get('term', 'N/A')} | Command: {entry.get('command', 'N/A')}")
        
    return "\n".join(text_lines)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_connections.append(websocket)
    
    # Send immediate initial status
    await broadcast_status()
    
    try:
        while True:
            data = await websocket.receive_text()
            try:
                message = json.loads(data)
                command = message.get("action")
                
                if command == "add_log":
                    if node.state == "leader" and node.is_alive:
                        entry_cmd = message.get("command")
                        entry = {
                            "term": node.current_term,
                            "command": entry_cmd,
                            "timestamp": str(time.time() if 'time' in globals() else asyncio.get_event_loop().time())
                        }
                        node.log.append(entry)
                        
                        event_data = {
                            "timestamp": str(asyncio.get_event_loop().time()),
                            "node": node.port,
                            "message": f"Added log entry: {entry_cmd}",
                            "state": node.state,
                            "term": node.current_term
                        }
                        await broadcast_event(event_data)
                        await websocket.send_json({"type": "response", "action": "add_log", "status": "success"})
                        await broadcast_status()
                    else:
                        await websocket.send_json({"type": "response", "action": "add_log", "status": "error", "message": "Not the leader or dead"})
                
                elif command == "kill":
                    node.stop()
                    await websocket.send_json({"type": "response", "action": "kill", "status": "success"})
                    await broadcast_status()
                    
                elif command == "restart":
                    node.start()
                    await websocket.send_json({"type": "response", "action": "restart", "status": "success"})
                    await broadcast_status()
                    
                elif command == "get_status":
                    await broadcast_status()
                    
            except json.JSONDecodeError:
                pass
    except WebSocketDisconnect:
        if websocket in active_connections:
            active_connections.remove(websocket)

@app.on_event("startup")
async def startup_event():
    global node
    # Extract port from env or args
    import os
    port_str = os.getenv("RAFT_PORT")
    if port_str:
        port = int(port_str)
    else:
        port = int(sys.argv[1]) if len(sys.argv) > 1 else 5001
        
    # Extract peers from env or args
    peers_str = os.getenv("PEER_ADDRESSES")
    if not peers_str:
        peers_str = sys.argv[2] if len(sys.argv) > 2 else "localhost:5002,localhost:5003"
        
    peers = [p.strip() for p in peers_str.split(",")] if peers_str else []

    node = RaftNode(port, peers)
    
    # We want status to update whenever state changes
    async def state_change_callback(event_data):
        await broadcast_event(event_data)
        await broadcast_status()
        
    node.set_state_change_callback(state_change_callback)
    
    # Start the gRPC server in the background
    asyncio.create_task(serve_grpc(node, port))
    
    # Start the node
    node.start()
    
    # Background task to push status periodically as heartbeat to UI
    async def status_loop():
        while True:
            await asyncio.sleep(1.0)
            await broadcast_status()
            
    asyncio.create_task(status_loop())

if __name__ == "__main__":
    import os
    port_str = os.getenv("RAFT_PORT")
    port = int(port_str) if port_str else (int(sys.argv[1]) if len(sys.argv) > 1 else 5001)
    uvicorn.run(app, host="0.0.0.0", port=port)
