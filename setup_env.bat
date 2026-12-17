@echo off
rem ============================================================
rem  AutoConsole - one-click Python + Prefect environment setup
rem  Creates .venv in the project root and installs Prefect +
rem  the project dependencies.
rem
rem  Usage:
rem    setup_env.bat              create/update .venv (default)
rem    setup_env.bat runtime      also build runtime\python after setup
rem ============================================================
setlocal EnableExtensions EnableDelayedExpansion
cd /d "%~dp0"

set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
set "MODE=%~1"
if "%MODE%"=="" set "MODE=venv"

echo.
echo ==========================================================
echo    AutoConsole - Prepare Python + Prefect environment
echo ==========================================================
echo.

rem ---- locate Python ----
set "SYS_PY="
where py >nul 2>nul
if %ERRORLEVEL%==0 (
    py -3 -c "import sys; raise SystemExit(0 if sys.version_info>=(3,10) else 1)" >nul 2>nul
    if !ERRORLEVEL!==0 (
        for /f "delims=" %%I in ('py -3 -c "import sys; print(sys.executable)"') do set "SYS_PY=%%I"
    )
)
if not defined SYS_PY (
    where python >nul 2>nul
    if !ERRORLEVEL!==0 (
        python -c "import sys; raise SystemExit(0 if sys.version_info>=(3,10) else 1)" >nul 2>nul
        if !ERRORLEVEL!==0 (
            for /f "delims=" %%I in ('python -c "import sys; print(sys.executable)"') do set "SYS_PY=%%I"
        )
    )
)

if not defined SYS_PY (
    echo   [X] Python 3.10+ not found.
    echo.
    echo       Install Python 3.10+ ^(3.12/3.14 recommended^) and make sure
    echo       "Add python.exe to PATH" is checked.
    echo.
    echo       Download : https://www.python.org/downloads/
    echo       Or winget: winget install Python.Python.3.12
    echo.
    pause
    exit /b 1
)

echo   [1/4] Found Python: %SYS_PY%
"%SYS_PY%" -c "import sys,platform; print('         Version: ' + sys.version.split()[0] + '  ' + platform.platform())"
echo.

rem ---- create venv ----
set "VENV_DIR=%~dp0.venv"
set "VENV_PY=%VENV_DIR%\Scripts\python.exe"

if exist "%VENV_PY%" (
    echo   [2/4] Virtual environment already exists: .venv ^(skip create^)
) else (
    echo   [2/4] Creating virtual environment: .venv ...
    "%SYS_PY%" -m venv "%VENV_DIR%"
    if errorlevel 1 (
        echo.
        echo   [X] Failed to create virtual environment.
        pause
        exit /b 1
    )
)
echo.

rem ---- install dependencies ----
echo   [3/4] Installing Prefect and project dependencies...
echo         ^(first run may take a few minutes^)
echo.
"%VENV_PY%" -m pip install --upgrade pip -i https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple
if errorlevel 1 goto pip_fail

"%VENV_PY%" -m pip install "prefect==3.8.7" "fastapi>=0.139,<0.150" -i https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple
if errorlevel 1 goto pip_fail

"%VENV_PY%" -m pip install -e . -i https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple
if errorlevel 1 goto pip_fail

echo.
echo   Dependencies installed.

rem ---- optional: build runtime ----
if /i "%MODE%"=="runtime" (
    echo.
    echo   [4/4] Building bundled runtime\python ...
    "%VENV_PY%" "%~dp0tools\build_runtime.py" --clean
    if errorlevel 1 (
        echo.
        echo   [X] Runtime build failed.
        pause
        exit /b 1
    )
) else (
    echo.
    echo   [4/4] Skip runtime build ^(run "setup_env.bat runtime" to build it^)
)

echo.
echo ==========================================================
echo    Environment ready
echo ==========================================================
echo.
echo   Venv   : %VENV_DIR%
"%VENV_PY%" -c "import sys; print('   Python : ' + sys.version.split()[0])"
"%VENV_PY%" -c "import prefect; print('   Prefect: ' + prefect.__version__)"
echo.
echo   Common commands:
echo     Start Prefect server : .venv\Scripts\python -m prefect server start
echo     Start control server : .venv\Scripts\python -m autoconsole serve
echo     Start worker agent   : .venv\Scripts\python -m autoconsole agent
echo.
echo   If you already have runtime\python, you can still use AutoConsole.bat.
echo.
pause
endlocal
exit /b 0

:pip_fail
echo.
echo   [X] Dependency installation failed. Check network / PyPI mirror access.
echo.
pause
endlocal
exit /b 1
