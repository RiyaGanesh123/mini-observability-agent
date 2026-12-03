
$ErrorActionPreference = "Stop"

Set-Location $PSScriptRoot

Clear-Host

Write-Host "====================================" -ForegroundColor Cyan
Write-Host "     MINI OBSERVABILITY AGENT" -ForegroundColor Cyan
Write-Host "====================================" -ForegroundColor Cyan

Write-Host "`n[1/3] Starting Docker services..."

docker compose up -d --wait

if ($LASTEXITCODE -ne 0) {
    throw "Docker services failed to start"
}

Write-Host "PostgreSQL and Receiver ready" -ForegroundColor Green

Write-Host "`n[2/3] Checking HTTPS connection..."

curl.exe --fail --silent --show-error --ssl-revoke-best-effort --cacert certs/ca.crt https://localhost:3001/health

if ($LASTEXITCODE -ne 0) {
    throw "Receiver health check failed"
}

Write-Host "`nSecure connection verified" -ForegroundColor Green

Write-Host "`n[3/3] Starting native Rust agent..."

cargo run -p agent

if ($LASTEXITCODE -ne 0) {
    throw "Agent exited with an error"
}
