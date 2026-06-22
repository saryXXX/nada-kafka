#!/bin/bash
set -e

echo "=== Checking System Dependencies ==="
if ! command -v node &> /dev/null; then
  echo "Error: Node.js is not installed."
  exit 1
fi
echo "✓ Node.js is installed: $(node -v)"

if ! command -v docker &> /dev/null; then
  echo "Error: Docker is not installed."
  exit 1
fi
echo "✓ Docker is installed"

echo "=== Installing npm Dependencies ==="
npm install

echo "=== Starting Apache Kafka (KRaft mode) Container ==="
docker compose up -d

echo ""
echo "=============================================="
echo "✓ Setup complete! Run './run.sh' to start the app."
echo "=============================================="
