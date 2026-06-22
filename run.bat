@echo off
echo === Verifying Apache Kafka Status ===
for /f "tokens=*" %%i in ('docker inspect -f "{{.State.Running}}" kafka 2^>nul') do set kafka_running=%%i
if "%kafka_running%" neq "true" (
  echo Kafka broker is not running. Starting Docker container...
  call docker compose up -d
) else (
  echo ✓ Kafka broker is running.
)

echo === Launching E-Commerce Microservices ^& API Gateway ===
call npm run dev
