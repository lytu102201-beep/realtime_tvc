@echo off
REM =====================================================
REM TradingView RealTime Launcher - Anti-Freeze Version
REM This script disables Quick Edit Mode before running
REM =====================================================

echo.
echo ====================================================
echo   TRADINGVIEW REALTIME - ANTI-FREEZE LAUNCHER
echo ====================================================
echo.

REM Check if PowerShell is available
where powershell >nul 2>nul
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] PowerShell is not available!
    echo [ERROR] Cannot disable Quick Edit Mode
    echo.
    echo Falling back to direct execution...
    if exist "supervisor.exe" (
        supervisor.exe
    ) else if exist "dist\realtime\supervisor.exe" (
        cd dist\realtime
        supervisor.exe
    ) else (
        echo [ERROR] supervisor.exe not found!
    )
    pause
    exit /b 1
)

REM Find the executable
set "EXE_PATH="
set "WORK_DIR=%~dp0"

if exist "%WORK_DIR%supervisor.exe" (
    set "EXE_PATH=%WORK_DIR%supervisor.exe"
) else if exist "%WORK_DIR%dist\realtime\supervisor.exe" (
    set "EXE_PATH=%WORK_DIR%dist\realtime\supervisor.exe"
)

if not defined EXE_PATH (
    echo [ERROR] Cannot find supervisor.exe!
    echo.
    echo Searched in:
    echo   - %WORK_DIR%supervisor.exe
    echo   - %WORK_DIR%dist\realtime\supervisor.exe
    echo.
    echo Please build the application first using:
    echo   supervisor-build.bat
    echo.
    pause
    exit /b 1
)

echo Found executable: %EXE_PATH%
echo.
echo Launching with Quick Edit Mode DISABLED...
echo.

REM Run PowerShell script to disable Quick Edit and start app
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0disable_quickedit.ps1" -ExePath "%EXE_PATH%"

echo.
echo Application closed.
pause
