@echo off
rem ============================================================
rem  AutoConsole - one click Prefect server launcher
rem  Uses the bundled runtime in runtime\python.
rem
rem  Optional environment overrides before running:
rem    set PREFECT_SERVER_API_HOST=127.0.0.1
rem    set PREFECT_SERVER_API_PORT=4200
rem ============================================================
setlocal EnableExtensions
cd /d "%~dp0"

set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
set "PY=%~dp0runtime\python\python.exe"

if not defined PREFECT_SERVER_API_HOST set "PREFECT_SERVER_API_HOST=0.0.0.0"

if exist "%PY%" goto runtime_ok

echo.
echo   [X] Bundled runtime not found: runtime\python\python.exe
echo.
echo       Copy the whole project folder, including the runtime\ folder.
echo.
pause
exit /b 1

:runtime_ok
echo.
echo   Prefect server API host : %PREFECT_SERVER_API_HOST%
echo   Press Ctrl+C to stop it.
echo.
"%PY%" -m prefect server start

echo.
echo Prefect server exited with code %ERRORLEVEL%.
pause
endlocal
exit /b %ERRORLEVEL%
