@echo off
echo === Checking System Dependencies ===
where node >nul 2>nul
if %errorlevel% neq 0 (
  echo Error: Node.js is not installed.
  exit /b 1
)
for /f "tokens=*" %%i in ('node -v') do set node_ver=%%i
echo ✓ Node.js is installed: %node_ver%

where docker >nul 2>nul
if %errorlevel% neq 0 (
  echo Error: Docker is not installed.
  exit /b 1
)
echo ✓ Docker is installed

echo === Installing npm Dependencies ===
call npm install

echo === Starting Apache Kafka (KRaft mode) Container ===
call docker compose up -d

echo ==============================================
echo ✓ Setup complete! Run 'run.bat' to start the app.
echo ==============================================
