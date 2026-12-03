$ErrorActionPreference = "Stop"

Set-Location $PSScriptRoot

Write-Host "Stopping Docker services..."

docker compose down

if ($LASTEXITCODE -ne 0) {
    throw "Failed to stop Docker services"
}

Write-Host "Docker services stopped" -ForegroundColor Green
Write-Host "Persistent database volume retained"