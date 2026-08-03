# Runs the orchestrator as a local JVM process (file discovery, partitioning, reaper).
# Requires an Oracle on localhost:1521/FREEPDB1 — `docker compose up -d oracle` provides one with
# exactly the credentials both apps default to.
#
#   .\run-local\orchestrator.ps1
#   .\run-local\orchestrator.ps1 -Port 9000

param([int]$Port = 8088)

. "$PSScriptRoot\env.ps1"

if (-not (Test-Path $OrchestratorJar)) {
    throw "$OrchestratorJar not found. Run .\run-local\build.ps1 first."
}

Write-Host "==> Orchestrator on http://localhost:$Port (Ctrl+C to stop)" -ForegroundColor Cyan
& java "-Dserver.port=$Port" -jar $OrchestratorJar
