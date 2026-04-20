import subprocess
import time
import os
import sys
import http.server
import socketserver
from pathlib import Path

# Dashboard server
class DashboardHandler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=os.path.join(os.path.dirname(__file__), 'dashboard'), **kwargs)

    def log_message(self, format, *args):
        pass # Suppress request logging

def start_dashboard_server(port=8080):
    handler = DashboardHandler
    with socketserver.TCPServer(("", port), handler) as httpd:
        print(f"📊 Dashboard server running at http://localhost:{port}")
        httpd.serve_forever()

def print_banner():
    banner = """
    ╔════════════════════════════════════════════════════════════╗
    ║   🚀 RAFT ASYNC/gRPC SIMULATOR                             ║
    ║                                                             ║
    ║   📊 Dashboard: http://localhost:8080                      ║
    ║   🔗 Nodes: localhost:5001, localhost:5002, localhost:5003 ║
    ╚════════════════════════════════════════════════════════════╝
    """
    print(banner)

if __name__ == "__main__":
    nodes = [
        (5001, "localhost:5002,localhost:5003"),
        (5002, "localhost:5001,localhost:5003"),
        (5003, "localhost:5001,localhost:5002"),
    ]

    print_banner()

    # Create logs directory if needed
    os.makedirs("logs", exist_ok=True)

    # Start dashboard in background
    dashboard_process = subprocess.Popen([sys.executable, "-c", 
        "import run_async; run_async.start_dashboard_server()"])

    # Start FastAPI nodes
    processes = []
    for port, peers in nodes:
        print(f"🚀 Starting Async Raft node on port {port}...")
        p = subprocess.Popen([sys.executable, "fastapi_app.py", str(port), peers])
        processes.append(p)
        time.sleep(0.5)

    print("\n✅ All async nodes started successfully!")
    print("📊 Open http://localhost:8080 in your browser\n")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n\n🛑 Shutting down Raft cluster...")
        for p in processes:
            p.terminate()
        dashboard_process.terminate()
        sys.exit(0)
