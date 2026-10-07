@echo off
rem ============================================================
rem  AutoConsole - worker machine launcher (no menu)
rem  Reads agent.conf next to this file.
rem  Optional override:  set AGENT_ARGS=--name gpu-01
rem ============================================================
setlocal EnableExtensions
cd /d "%~dp0"

set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
set "PYTHONPATH=%CD%;%PYTHONPATH%"
set "PY=%~dp0runtime\python\python.exe"

if exist "%PY%" goto runtime_ok

echo.
echo   [X] Bundled runtime not found: runtime\python\python.exe
echo.
echo       Copy the whole project folder, including the runtime\ folder.
echo.
pause
exit /b 1

:runtime_ok
"%PY%" -m autoconsole agent %AGENT_ARGS%

echo.
echo Agent stopped with code %ERRORLEVEL%.
pause
endlocal
exit /b %ERRORLEVEL%
