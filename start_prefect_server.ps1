# AutoConsole - one click Prefect server launcher (bundled runtime)
#
# Optional environment overrides before running:
#   $env:PREFECT_SERVER_API_HOST = "127.0.0.1"
#   $env:PREFECT_SERVER_API_PORT = "4200"

$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $MyInvocation.MyCommand.Path
$python = Join-Path $root "runtime\python\python.exe"

if (-not (Test-Path -LiteralPath $python)) {
    Write-Host ""
    Write-Host "  [X] Bundled runtime not found: runtime\python\python.exe" -ForegroundColor Red
    Write-Host ""
    Write-Host "      Copy the whole project folder, including the runtime\ folder."
    Write-Host ""
    Read-Host "Press Enter to exit"
    exit 1
}

$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
if (-not $env:PREFECT_SERVER_API_HOST) { $env:PREFECT_SERVER_API_HOST = "0.0.0.0" }

Write-Host ""
Write-Host "  Prefect server API host : $env:PREFECT_SERVER_API_HOST"
Write-Host "  Press Ctrl+C to stop it."
Write-Host ""

& $python -m prefect server start
$code = $LASTEXITCODE

Write-Host ""
Write-Host "Prefect server exited with code $code."
Read-Host "Press Enter to exit"
exit $code
