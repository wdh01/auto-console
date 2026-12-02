@echo off
cd /d "%~dp0"

set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
set "PY=%~dp0runtime\python\python.exe"

if not defined PREFECT_SERVER_API_HOST set "PREFECT_SERVER_API_HOST=0.0.0.0"
set "PATH=%~dp0runtime\python;%PATH%"