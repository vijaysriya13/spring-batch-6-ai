# Generates a synthetic data file + control file pair into data\.
#
#   .\run-local\datagen.ps1 -Type transactions
#   .\run-local\datagen.ps1 -Type purchases
#   .\run-local\datagen.ps1 -Type accounts
#
# The datagen profiles disable both the web server and the DataSource, so this needs no database.

param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("accounts", "transactions", "purchases")]
    [string]$Type
)

. "$PSScriptRoot\env.ps1"

if (-not (Test-Path $OrchestratorJar)) {
    throw "$OrchestratorJar not found. Run .\run-local\build.ps1 first."
}

# The accounts generator predates the per-type profiles and is still plain "datagen".
$profileName = if ($Type -eq "accounts") { "datagen" } else { "datagen-$Type" }

# Overrides the `local` profile from env.ps1: datagen must run standalone, and the data-dir
# override from config\application-local.yml is passed explicitly instead.
$env:SPRING_PROFILES_ACTIVE = $profileName
$env:INGESTION_DATA_DIR = Join-Path $RepoRoot "data"

Write-Host "==> Generating $Type into $env:INGESTION_DATA_DIR" -ForegroundColor Cyan
& java -jar $OrchestratorJar
