@echo off
setlocal

echo ===================================================
echo Stock Market Data Pipeline - Automated Launcher
echo ===================================================

:: Check if .env exists
if not exist .env (
    echo [WARNING] .env file not found!
    echo Creating .env from .env.example...
    copy .env.example .env
    echo [IMPORTANT] Please edit .env with your API key and database credentials.
    echo Opening .env for you...
    notepad .env
    pause
)

:: Check Docker is running
docker info >nul 2>&1
if %errorlevel% neq 0 (
    echo [ERROR] Docker is not running!
    echo Please start Docker Desktop and try again.
    pause
    exit /b 1
)

echo.
echo [1/4] Stopping existing containers...
docker-compose down -v

echo.
echo [2/4] Building Docker images...
docker-compose build
if %errorlevel% neq 0 (
    echo [ERROR] Build failed! Check your internet connection.
    pause
    exit /b 1
)

echo.
echo [3/4] Starting services...
docker-compose up -d
if %errorlevel% neq 0 (
    echo [ERROR] Failed to start services!
    pause
    exit /b 1
)

echo.
echo [4/4] Waiting for Airflow to initialize (this may take a minute)...
timeout /t 30 /nobreak >nul

echo.
echo ===================================================
echo Pipeline Deployed Successfully!
echo ===================================================
echo.
echo Access Airflow UI: http://localhost:8080
echo Login: airflow / airflow
echo.
echo To stop the pipeline, run: docker-compose down
echo.
pause
