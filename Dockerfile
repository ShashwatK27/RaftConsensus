FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application files
COPY . .

# Create logs directory
RUN mkdir -p logs

# Default to running a single node (port passed as env var or arg)
ENV RAFT_PORT=5001
ENV PEER_ADDRESSES="raft-node2:5002,raft-node3:5003"

# Expose ports (FastAPI + gRPC)
EXPOSE 5001-5010
EXPOSE 6001-6010

# Run the node
CMD ["python", "fastapi_app.py"]
