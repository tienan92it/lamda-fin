#!/bin/bash

# Script to stop all running components
# Usage: ./scripts/stop_all.sh

set -e

echo "🛑 Stopping Lambda Trading Data Platform"
echo "========================================"

# Check if PID file exists
if [ -f /tmp/lambda-fin-pids.txt ]; then
    echo "Stopping all components..."
    
    while read pid; do
        if ps -p $pid > /dev/null 2>&1; then
            echo "Killing process $pid"
            kill $pid 2>/dev/null || true
        fi
    done < /tmp/lambda-fin-pids.txt
    
    rm -f /tmp/lambda-fin-pids.txt
    echo "✓ All components stopped"
else
    echo "No running components found"
fi

echo ""
echo "To stop Docker services, run: docker-compose down"

