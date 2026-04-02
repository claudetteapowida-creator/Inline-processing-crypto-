@echo off
setlocal EnableDelayedExpansion
title BTC Elite Trading Terminal v5.3

:: ============================================================
:: BTC Elite Trading Terminal v5.3 — Windows 11 Startup Script
:: Double-click this file to start the terminal.
:: ============================================================

echo.
echo  ============================================================
echo   BTC ELITE TRADING TERMINAL v5.3
echo   Paper + Live Trading Bot
echo  ============================================================
echo.

:: ── Step 1: Check Python ────────────────────────────────────
where python >nul 2>&1
if %errorlevel% neq 0 (
    echo [ERROR] Python not found. Install from https://python.org
    echo         Make sure to check "Add Python to PATH" during install.
    pause
    exit /b 1
)

for /f "tokens=2 delims= " %%v in ('python --version 2^>^&1') do set PY_VER=%%v
echo [OK] Python %PY_VER% found

:: ── Step 2: Create .env if missing ──────────────────────────
if not exist ".env" (
    echo [SETUP] .env not found — creating from .env.example ...
    copy ".env.example" ".env" >nul
    echo [SETUP] .env created. Edit it to configure your settings.
    echo.
)

:: ── Step 3: Create logs directory ───────────────────────────
if not exist "logs" mkdir logs

:: ── Step 4: Install dependencies ────────────────────────────
echo [DEPS] Checking dependencies...
python -c "import fastapi, uvicorn, websockets, aiohttp, pandas, numpy, sqlmodel, aiosqlite" >nul 2>&1
if %errorlevel% neq 0 (
    echo [DEPS] Installing requirements...
    python -m pip install -r requirements.txt --quiet
    if %errorlevel% neq 0 (
        echo [ERROR] Dependency installation failed.
        echo         Try running: python -m pip install -r requirements.txt
        pause
        exit /b 1
    )
    echo [DEPS] All dependencies installed.
) else (
    echo [DEPS] All dependencies present.
)

:: ── Step 5: Launch ──────────────────────────────────────────
echo.
echo [START] Launching BTC Elite Trading Terminal...
echo [START] Open your browser at: http://127.0.0.1:8000
echo [START] Press Ctrl+C to stop.
echo.

python main.py

if %errorlevel% neq 0 (
    echo.
    echo [ERROR] Terminal exited with an error. Check logs\btc_elite.log
    pause
)
