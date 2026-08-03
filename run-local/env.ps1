# Dot-source this from the other run-local scripts: . "$PSScriptRoot\env.ps1"
#
# Pins the toolchain for a local (no application containers) run. The machine's JAVA_HOME points
# at JDK 17 and `java` on PATH is 18, but both modules target Java 21 — so the JDK is set here
# rather than relying on the ambient environment. Maven is not on PATH either; IntelliJ's bundled
# copy is used instead of requiring a separate install.

$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot

# --- JDK 21 ---
$Jdk = "C:\Users\Vijay\.jdks\ms-21.0.11"
if (-not (Test-Path "$Jdk\bin\java.exe")) {
    throw "JDK 21 not found at $Jdk. Edit run-local\env.ps1 to point at your JDK 21."
}
$env:JAVA_HOME = $Jdk
$env:PATH = "$Jdk\bin;$env:PATH"

# --- Maven (IntelliJ's bundled copy; no separate install needed) ---
$Mvn = "C:\Users\Vijay\AppData\Local\Programs\IntelliJ IDEA Community Edition\plugins\maven\lib\maven3\bin\mvn.cmd"
if (-not (Test-Path $Mvn)) {
    $onPath = Get-Command mvn -ErrorAction SilentlyContinue
    if ($null -eq $onPath) {
        throw "Maven not found. Install it, or edit `$Mvn in run-local\env.ps1."
    }
    $Mvn = $onPath.Source
}

# --- Spring config ---
# config\ is git-ignored and overlays BOTH apps; the trailing slash marks it as a directory.
$env:SPRING_CONFIG_ADDITIONAL_LOCATION = "file:///" + ($RepoRoot -replace '\\', '/') + "/config/"
$env:SPRING_PROFILES_ACTIVE = "local"

$OrchestratorJar = Join-Path $RepoRoot "orchestrator\target\orchestrator-1.0.0.jar"
$IngestionJar    = Join-Path $RepoRoot "ingestion\target\ingestion-1.0.0.jar"
