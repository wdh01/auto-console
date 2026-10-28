@echo off
rem ============================================================
rem  AutoConsole - one click launcher
rem  Runs the bundled Python + Prefect. Nothing to install.
rem
rem    AutoConsole.bat            interactive menu
rem    AutoConsole.bat serve      control server + web GUI
rem    AutoConsole.bat agent      worker agent (reads agent.conf)
rem    AutoConsole.bat info       show the bundled runtime details
rem
rem  Optional environment overrides:
rem    set SERVER_ARGS=--port 9000
rem    set AGENT_ARGS=--name gpu-01
rem ============================================================
setlocal EnableExtensions EnableDelayedExpansion
cd /d "%~dp0"

set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
set "PYTHONPATH=%CD%;%PYTHONPATH%"
set "PY=%~dp0runtime\python\python.exe"
set "MENU=0"
set "BLANKS=0"

if exist "%PY%" goto runtime_ok

echo.
echo   [X] Bundled runtime not found: runtime\python\python.exe
echo.
echo       Copy the whole project folder, including the runtime\ folder.
echo       Or install Python yourself and run: pip install -e .
echo.
pause
exit /b 1

:runtime_ok
if "%~1"=="" (
    set "MENU=1"
    goto menu
)
if /i "%~1"=="serve" goto sub_serve
if /i "%~1"=="agent" goto sub_agent
if /i "%~1"=="info" goto sub_info
if /i "%~1"=="help" goto usage
if /i "%~1"=="-h" goto usage
if /i "%~1"=="--help" goto usage
echo unknown argument: %~1
goto usage

:usage
echo.
echo   AutoConsole
echo     AutoConsole.bat          open the menu
echo     AutoConsole.bat serve    start the control server
echo     AutoConsole.bat agent    start the worker agent
echo     AutoConsole.bat info     show the bundled runtime
echo.
echo   Edit agent.conf for the worker connection settings.
echo.
endlocal
exit /b 0

rem ------------------------------------------------------------
:menu
cls
echo ==========================================================
echo    AutoConsole   -   Prefect control plane
echo ==========================================================
echo.
echo    1  Start the server and open the web GUI
echo    2  Show the bundled runtime
echo    0  Quit
echo.
set "PICK="
set /p "PICK=    Enter 1 or 2, 0 to quit, Enter alone starts the server: "
if not defined PICK (
    set /a BLANKS+=1
    if !BLANKS! GEQ 2 goto bye
    set "PICK=1"
    goto dispatch
)
set "BLANKS=0"

:dispatch
if "%PICK%"=="1" goto sub_serve
if "%PICK%"=="2" goto sub_info
if "%PICK%"=="0" goto bye
echo    [%PICK%] is not a valid choice.
timeout /t 2 >nul
goto menu

rem ------------------------------------------------------------
:sub_serve
cls
echo Starting the Prefect server in a new window...
start "Prefect Server" /D "%CD%" cmd /k call start_prefect_server.bat
ping -n 3 127.0.0.1 >nul
echo.
echo Starting the control server...
echo Close this window or press Ctrl+C to stop it.
echo.
"%PY%" -m autoconsole serve %SERVER_ARGS%
echo.
echo Control server exited with code %ERRORLEVEL%.
goto return

rem ------------------------------------------------------------
:sub_agent
cls
echo Starting the worker agent...
echo Close this window or press Ctrl+C to stop the agent.
echo.
"%PY%" -m autoconsole agent %AGENT_ARGS%
echo.
echo Agent exited with code %ERRORLEVEL%.
goto return

rem ------------------------------------------------------------
:sub_info
cls
echo.
echo   Project folder : %CD%
"%PY%" -c "import sys, platform; print('   Python        : ' + sys.version.split()[0] + '  ' + platform.platform()); print('   sys.prefix    : ' + sys.prefix)"
echo.
echo   Bundled packages:
"%PY%" -c "import prefect, fastapi, uvicorn, websockets, httpx; print('     prefect     : ' + prefect.__version__); print('     fastapi     : ' + fastapi.__version__); print('     uvicorn     : ' + uvicorn.__version__); print('     websockets  : ' + websockets.__version__); print('     httpx       : ' + httpx.__version__)"
echo.
echo   Script folder : %CD%\Scripts
echo   Data folder   : %CD%\data
echo.
goto return

rem ------------------------------------------------------------
:return
set "BLANKS=0"
if not "%MENU%"=="1" goto bye
echo.
pause
goto menu

:bye
echo Bye.
endlocal
exit /b 0
