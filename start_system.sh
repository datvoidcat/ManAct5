#!/bin/bash

# Distributed Auction System - Launcher Script
# Starts multiple auction nodes in separate processes

NODES=3
AUCTION_DURATION=100
BASE_PORT=5000

# Color output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}Starting Distributed Auction System${NC}"
echo "Number of nodes: $NODES"
echo "Auction duration: $AUCTION_DURATION seconds"
echo "Base port: $BASE_PORT"
echo ""

# Kill any existing nodes
echo "Cleaning up existing processes..."
pkill -f "python.*auction_node.py" 2>/dev/null || true
sleep 1

# Start nodes
declare -a PIDS
for i in $(seq 0 $((NODES-1))); do
    PORT=$((BASE_PORT + i))
    
    # Build replica ports list (all other ports)
    REPLICA_PORTS=""
    for j in $(seq 0 $((NODES-1))); do
        if [ $i -ne $j ]; then
            REPLICA_PORTS="$REPLICA_PORTS $((BASE_PORT + j))"
        fi
    done
    
    echo -e "${YELLOW}Starting Node $i on port $PORT (sync replication enabled)${NC}"
    # Start nodes with --sync to enable synchronous replication for deterministic tests
    python3 auction_node.py $i $PORT $REPLICA_PORTS --duration $AUCTION_DURATION --sync &
    PIDS[$i]=$!
done

echo ""
echo -e "${GREEN}All nodes started!${NC}"
echo "Node PIDs: ${PIDS[@]}"
echo ""
echo "To start a client in another terminal, run:"
echo "  python3 auction_client.py $BASE_PORT $((BASE_PORT+1)) $((BASE_PORT+2))"
echo ""
echo "Press Ctrl+C to stop all nodes"
echo ""

# Wait for interruption
trap 'kill "${PIDS[@]}" 2>/dev/null; echo "Stopping all nodes..."; exit 0' INT

for pid in "${PIDS[@]}"; do
    wait $pid
done
