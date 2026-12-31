$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path ".venv\Scripts\python.exe")) {
    Write-Host "[*] Creating virtual environment..."
    python -m venv .venv
    .\.venv\Scripts\python.exe -m pip install -r requirements.txt
}

if (Test-Path ".env") {
    Write-Host "[*] Using .env"
} else {
    Write-Host "[*] No .env found; using defaults (127.0.0.1:8787, model shixiaowen)"
}

.\.venv\Scripts\python.exe app.py
