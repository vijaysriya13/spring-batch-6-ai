# Runs one ingestion worker as a local JVM process. Start several in separate terminals to
# exercise chunk claiming across workers.
#
#   .\run-local\worker.ps1 -WorkerId w1 -Port 8081
#   .\run-local\worker.ps1 -WorkerId w2 -Port 8082
#
# WorkerId matters as much as Port: without it every local JVM falls back to the hostname, so all
# workers would share a single worker_heartbeat row. The reaper decides liveness from that row, so
# collapsing them hides dead workers and breaks chunk recovery.

param(
    [Parameter(Mandatory = $true)][string]$WorkerId,
    [Parameter(Mandatory = $true)][int]$Port
)

. "$PSScriptRoot\env.ps1"

if (-not (Test-Path $IngestionJar)) {
    throw "$IngestionJar not found. Run .\run-local\build.ps1 first."
}

$env:WORKER_ID = $WorkerId

Write-Host "==> Worker '$WorkerId' on http://localhost:$Port (Ctrl+C to stop)" -ForegroundColor Cyan
& java "-Dserver.port=$Port" -jar $IngestionJar
