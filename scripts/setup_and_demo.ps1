$ErrorActionPreference = "Stop"

if (-not (Test-Path ".env")) {
    Write-Error "Missing .env file. Copy .env.example to .env and set GEMINI_API_KEY (or another supported key)."
    exit 1
}

Write-Host "Building and starting cityops-mcp and Hermes Agent containers..."
docker compose up -d --build

Write-Host "Waiting for cityops-mcp healthcheck..."
$ready = $false
for ($i = 0; $i -lt 30; $i++) {
    try {
        $resp = Invoke-RestMethod -Uri "http://127.0.0.1:8000/health" -TimeoutSec 3
        if ($resp.status -eq "ok") {
            $ready = $true
            break
        }
    } catch {
        Start-Sleep -Seconds 2
    }
}

if (-not $ready) {
    Write-Error "cityops-mcp failed to pass healthcheck."
    exit 1
}

Write-Host "Running scripted multi-session Hermes Agent demo..."
python scripts/run_multi_session_demo.py --mode docker