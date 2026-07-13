# benchmark.ps1 - measure ingestion throughput across chunk-size x commit-interval pairs
#
# Prerequisites
#   - docker compose is running with the oracle service healthy
#   - data/accounts.csv exists (run datagen first if not)
#   - orchestrator and ingestion images are built
#
# Usage: .\benchmark.ps1 [-Workers 3]

param([int]$Workers = 3)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Continue"

$OracleConn = "ingest/ingest@//localhost:1521/FREEPDB1"
# Formatting so a query prints just its value(s) on one line (no banner/headers/feedback).
$SqlSet = "SET HEADING OFF FEEDBACK OFF PAGESIZE 0 VERIFY OFF ECHO OFF TRIMSPOOL ON LINESIZE 32767"

$pairs = @(
    [PSCustomObject]@{ ChunkSize =  5000; CommitInterval =  500 }
    [PSCustomObject]@{ ChunkSize =  5000; CommitInterval = 1000 }
    [PSCustomObject]@{ ChunkSize = 10000; CommitInterval =  500 }
    [PSCustomObject]@{ ChunkSize = 10000; CommitInterval = 1000 }
    [PSCustomObject]@{ ChunkSize = 25000; CommitInterval =  500 }
    [PSCustomObject]@{ ChunkSize = 25000; CommitInterval = 1000 }
    [PSCustomObject]@{ ChunkSize = 25000; CommitInterval = 2000 }
    [PSCustomObject]@{ ChunkSize = 50000; CommitInterval = 1000 }
    [PSCustomObject]@{ ChunkSize = 50000; CommitInterval = 2000 }
)

function Invoke-Sql([string]$sql) {
    # Fire-and-forget: run one statement, discard output.
    $script = "$SqlSet`n$sql;`nEXIT;`n"
    $script | docker compose exec -T oracle sqlplus -s $OracleConn | Out-Null
}

function Query-Sql([string]$sql) {
    # Returns the trimmed single-line result of a scalar / pipe-concatenated query.
    $script = "$SqlSet`n$sql;`nEXIT;`n"
    $out = $script | docker compose exec -T oracle sqlplus -s $OracleConn
    return ($out -join "`n").Trim()
}

function Reset-DbState {
    Write-Host "  Resetting DB..." -NoNewline
    # Delete the manifest entirely so the orchestrator re-inserts it on startup and calls
    # partition() fresh. A status-only reset is not enough: FileDiscoveryService skips any
    # file whose (name, checksum) already exists in the table regardless of status.
    Invoke-Sql "DELETE FROM skipped_row WHERE manifest_id IN (SELECT id FROM file_manifest WHERE file_name = 'accounts.csv')"
    Invoke-Sql "DELETE FROM ingestion_chunk WHERE manifest_id IN (SELECT id FROM file_manifest WHERE file_name = 'accounts.csv')"
    Invoke-Sql "DELETE FROM file_manifest WHERE file_name = 'accounts.csv'"
    Invoke-Sql "TRUNCATE TABLE account"
    # Oracle has no TRUNCATE ... CASCADE; clear the Spring Batch metadata child->parent.
    Invoke-Sql "DELETE FROM BATCH_STEP_EXECUTION_CONTEXT"
    Invoke-Sql "DELETE FROM BATCH_STEP_EXECUTION"
    Invoke-Sql "DELETE FROM BATCH_JOB_EXECUTION_CONTEXT"
    Invoke-Sql "DELETE FROM BATCH_JOB_EXECUTION_PARAMS"
    Invoke-Sql "DELETE FROM BATCH_JOB_EXECUTION"
    Invoke-Sql "DELETE FROM BATCH_JOB_INSTANCE"
    Write-Host " done"
}

function Wait-ForManifestStatus([string]$target, [int]$timeoutSec) {
    $waited = 0
    while ($waited -lt $timeoutSec) {
        Start-Sleep -Seconds 2
        $waited += 2
        $status = Query-Sql "SELECT status FROM file_manifest FETCH FIRST 1 ROW ONLY"
        if ($status -eq $target) { return $waited }
    }
    return -1
}

$results = [System.Collections.ArrayList]::new()

foreach ($pair in $pairs) {
    $cs = $pair.ChunkSize
    $ci = $pair.CommitInterval
    $approxChunks = [math]::Ceiling(100000 / $cs)

    Write-Host ""
    Write-Host ("=== chunk-size={0,-6} commit-interval={1,-5} (~{2} chunks  {3} workers) ===" -f $cs, $ci, $approxChunks, $Workers) -ForegroundColor Cyan

    Reset-DbState

    # Restart orchestrator with new chunk-size so it re-partitions the DISCOVERED manifest
    Write-Host "  Starting orchestrator (chunk-size=$cs)..." -NoNewline
    $env:CHUNK_SIZE     = "$cs"
    $env:COMMIT_INTERVAL = "$ci"
    docker compose up -d --force-recreate orchestrator | Out-Null

    $waited = Wait-ForManifestStatus "PROCESSING" 90
    if ($waited -lt 0) {
        $got = Query-Sql "SELECT status FROM file_manifest FETCH FIRST 1 ROW ONLY"
        Write-Host " TIMEOUT (manifest is '$got')" -ForegroundColor Red
        continue
    }
    Write-Host " PROCESSING after ${waited}s"

    # Restart ingestion workers with new commit-interval
    Write-Host "  Starting $Workers ingestion workers (commit-interval=$ci)..."
    docker compose up -d --force-recreate --scale "ingestion=$Workers" ingestion | Out-Null

    # Poll until COMPLETED / FAILED or timeout
    $polled = 0
    $manifestStatus = ""
    while ($polled -lt 300) {
        Start-Sleep -Seconds 4
        $polled += 4
        $manifestStatus = Query-Sql "SELECT status FROM file_manifest FETCH FIRST 1 ROW ONLY"
        $done  = Query-Sql "SELECT count(*) FROM ingestion_chunk WHERE state IN ('COMPLETED','FAILED')"
        $total = Query-Sql "SELECT count(*) FROM ingestion_chunk"
        Write-Host ("    [{0,3}s] {1,-12} chunks {2}/{3}" -f $polled, $manifestStatus, $done, $total)
        if ($manifestStatus -in @("COMPLETED", "FAILED")) { break }
    }

    if ($manifestStatus -ne "COMPLETED") {
        Write-Host "  ENDED with status=$manifestStatus after ${polled}s" -ForegroundColor Red
        $null = $results.Add([PSCustomObject]@{
            ChunkSize = $cs; CommitInterval = $ci; Chunks = $approxChunks
            WallSec = "N/A"; Written = "N/A"; Throughput = "N/A"; AvgChunkMs = "N/A"
        })
        continue
    }

    # Collect DB-side wall-clock and per-chunk timing. Oracle timestamp subtraction yields an
    # INTERVAL DAY TO SECOND, so seconds are derived via EXTRACT. Emit one pipe-delimited line.
    $secsFromInterval = "extract(day from {0})*86400 + extract(hour from {0})*3600 + extract(minute from {0})*60 + extract(second from {0})"
    $wallExpr = $secsFromInterval -f "(max(completed_at) - min(started_at))"
    $avgExpr  = $secsFromInterval -f "(completed_at - started_at)"
    $metricsSql = @"
SELECT count(*) || '|' ||
       nvl(sum(records_written),0) || '|' ||
       round($wallExpr, 2) || '|' ||
       round(avg($avgExpr) * 1000, 0)
FROM ingestion_chunk
"@
    $row    = Query-Sql $metricsSql
    $parts  = $row -split '\|'
    $dbChunks   = $parts[0].Trim()
    $written    = [long]  $parts[1].Trim()
    $wallSec    = [double]$parts[2].Trim()
    $avgChunkMs = $parts[3].Trim()
    $throughput = if ($wallSec -gt 0) { [math]::Round($written / $wallSec) } else { 0 }

    Write-Host ("  COMPLETED  wall={0}s  written={1}  throughput={2}/s  avg-chunk={3}ms" -f `
        $wallSec, $written, $throughput, $avgChunkMs) -ForegroundColor Green

    $null = $results.Add([PSCustomObject]@{
        ChunkSize    = $cs
        CommitInterval = $ci
        Chunks       = $dbChunks
        WallSec      = $wallSec
        Written      = $written
        "Rec/s"      = $throughput
        AvgChunkMs   = $avgChunkMs
    })
}

# Results table
Write-Host ""
Write-Host ("====== BENCHMARK RESULTS  ({0} workers) ======" -f $Workers) -ForegroundColor Yellow
$results | Sort-Object WallSec | Format-Table -AutoSize
