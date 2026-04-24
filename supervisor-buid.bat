@echo off
REM Builds Supervisor.exe into dist\realtime using pkg (or npx pkg)
REM Usage: run this from the repo root (double-click or run in PowerShell/CMD)

setlocal enabledelayedexpansion

REM script directory (repo root)
set ROOT_DIR=%~dp0
if "%ROOT_DIR:~-1%"=="\" set ROOT_DIR=%ROOT_DIR:~0,-1%

set TOOLS_DIR=%ROOT_DIR%\tools
set DIST_DIR=%ROOT_DIR%\dist\realtime

echo Building Supervisor EXE into: %DIST_DIR%\Supervisor.exe

if not exist "%DIST_DIR%" (
	echo Creating directory %DIST_DIR%
	mkdir "%DIST_DIR%"
)
REM Copy convenience run script into dist/realtime so packaged folder contains helper to launch without QuickEdit
if exist "%ROOT_DIR%\run_without_quickedit_supervisor.bat" (
	echo Copying run_without_quickedit_supervisor.bat to %DIST_DIR%
	copy /Y "%ROOT_DIR%\run_without_quickedit_supervisor.bat" "%DIST_DIR%\run_without_quickedit_supervisor.bat" >nul
) else (
	echo Note: no run_without_quickedit_supervisor.bat found in repo root; skipping copy
)

REM Use npx pkg to avoid requiring global install of pkg
echo Running: npx pkg "%TOOLS_DIR%\supervisor.js" --targets node16-win-x64 --output "%DIST_DIR%\Supervisor.exe"
npx pkg "%TOOLS_DIR%\supervisor.js" --targets node16-win-x64 --output "%DIST_DIR%\Supervisor.exe"
if %ERRORLEVEL% NEQ 0 (
	echo.
	echo ERROR: pkg build failed (exit %ERRORLEVEL%).
	echo Try installing pkg globally and re-run: npm install -g pkg
	exit /b %ERRORLEVEL%
)

echo Build succeeded: %DIST_DIR%\Supervisor.exe

endlocal
