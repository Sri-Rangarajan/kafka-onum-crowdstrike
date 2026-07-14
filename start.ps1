# One-shot bring-up: run this AFTER rebooting (WSL2 needs the reboot to activate).
# Starts Docker Desktop, waits for the engine, then launches + tests the cluster.
#
#   ./start.ps1
#
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$docker = "$env:ProgramFiles\Docker\Docker\resources\bin\docker.exe"
$desktop = "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"

if (-not (Test-Path $docker)) { throw "docker.exe not found - is Docker Desktop installed?" }

# Start Docker Desktop if the engine isn't up yet.
& $docker info *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Host "Starting Docker Desktop..."
    Start-Process $desktop
    Write-Host "Waiting for the Docker engine (first launch can take 1-2 min; accept the license if prompted)..."
    $deadline = (Get-Date).AddMinutes(5)
    do {
        Start-Sleep -Seconds 5
        & $docker info *> $null
        $up = ($LASTEXITCODE -eq 0)
        if (-not $up) { Write-Host "  ...still starting" }
    } until ($up -or (Get-Date) -gt $deadline)
    if (-not $up) { throw "Docker engine did not become ready in time. Open Docker Desktop manually, then re-run ./start.ps1" }
}
Write-Host "Docker engine is up." -ForegroundColor Green

if (-not (Test-Path ".env")) { Copy-Item ".env.example" ".env"; Write-Host "Created .env from .env.example" }

Write-Host "`nBringing up the 3-node Kafka cluster..."
& $docker compose up -d

Write-Host "`nWaiting for brokers to report healthy..."
$deadline = (Get-Date).AddMinutes(3)
do {
    Start-Sleep -Seconds 5
    $healthy = (& $docker compose ps --format "{{.Health}}" | Select-String "healthy").Count
    Write-Host "  healthy brokers: $healthy/3"
} until ($healthy -ge 3 -or (Get-Date) -gt $deadline)

& $docker compose ps

Write-Host "`nCreating topic + sending 20 test events..."
./scripts/create-topic.ps1
./scripts/produce-test.ps1 20

Write-Host "`nCluster is up. Consume with: ./scripts/consume.ps1" -ForegroundColor Green
Write-Host "Stream end-to-end to Onum:  ./stream.ps1   (see PIPELINE.md)" -ForegroundColor Green
