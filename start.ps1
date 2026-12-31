$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path ".venv\Scripts\python.exe")) {
    Write-Host "[*] Creating virtual environment..."
    python -m venv .venv
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Failed to create .venv"
        exit 1
    }
}

Write-Host "[*] Installing/repairing dependencies..."
.\.venv\Scripts\python.exe -m pip install --disable-pip-version-check -r requirements.txt
if ($LASTEXITCODE -ne 0) {
    Write-Error "Dependency installation failed"
    exit 1
}

if (Test-Path ".env") {
    Write-Host "[*] Using .env"
} else {
    Write-Host "[*] No .env found; using defaults (127.0.0.1:8787, model shixiaowen)"
}

.\.venv\Scripts\python.exe app.py
