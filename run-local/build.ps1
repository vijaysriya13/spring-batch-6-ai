# Builds both modules. There is no aggregator POM, so each is built separately.
#
#   .\run-local\build.ps1            # build both, skipping tests
#   .\run-local\build.ps1 -Test      # run the unit tests too (no database needed)

param([switch]$Test)

. "$PSScriptRoot\env.ps1"

foreach ($module in @("orchestrator", "ingestion")) {
    $pom = Join-Path $RepoRoot "$module\pom.xml"
    Write-Host "==> Building $module" -ForegroundColor Cyan
    if ($Test) {
        & $Mvn -f $pom package
    } else {
        & $Mvn -f $pom package -DskipTests
    }
    if ($LASTEXITCODE -ne 0) { throw "$module build failed (exit $LASTEXITCODE)" }
}

Write-Host "==> Built:" -ForegroundColor Green
Write-Host "    $OrchestratorJar"
Write-Host "    $IngestionJar"
