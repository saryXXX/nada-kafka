#!/bin/bash
set -e

echo "=== Verifying Apache Kafka Status ==="
if [ "$(docker inspect -f '{{.State.Running}}' kafka 2>/dev/null)" != "true" ]; then
  echo "Kafka broker is not running. Starting Docker container..."
  docker compose up -d
else
  echo "✓ Kafka broker is running."
fi

echo "=== Launching E-Commerce Microservices & API Gateway ==="
npm run dev
