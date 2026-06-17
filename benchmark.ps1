# benchmark.ps1 - measure ingestion throughput across chunk-size x commit-interval pairs
#
# Prerequisites
#   - docker compose is running with postgres healthy
#   - data/accounts.csv exists (run datagen first if not)
#   - orchestrator and ingestion images are built
#
# Usage: .\benchmark.ps1 [-Workers 3]

param([int]$Workers = 3)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Continue"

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

function Invoke-Psql([string]$sql) {
    # Fire-and-forget: run SQL, discard output, propagate errors via exit code
    docker compose exec -T postgres psql -U ingest -d ingestion -c $sql | Out-Null
}

function Query-Psql([string]$sql) {
    # Returns trimmed scalar / tab-separated row from an unaligned query
    $out = docker compose exec -T postgres psql -U ingest -d ingestion -t -A -F "|" -c $sql
    return ($out -join "`n").Trim()
}

function Reset-DbState {
    Write-Host "  Resetting DB..." -NoNewline
    # Delete the manifest entirely so the orchestrator re-inserts it on startup and calls
    # partition() fresh. A status-only reset is not enough: FileDiscoveryService skips any
    # file whose (name, checksum) already exists in the table regardless of status.
    Invoke-Psql "DELETE FROM skipped_row WHERE manifest_id IN (SELECT id FROM file_manifest WHERE file_name = 'accounts.csv')"
    Invoke-Psql "DELETE FROM ingestion_chunk WHERE manifest_id IN (SELECT id FROM file_manifest WHERE file_name = 'accounts.csv')"
    Invoke-Psql "DELETE FROM file_manifest WHERE file_name = 'accounts.csv'"
    Invoke-Psql "TRUNCATE account"
    Invoke-Psql "TRUNCATE BATCH_JOB_INSTANCE CASCADE"
    Write-Host " done"
}

function Wait-ForManifestStatus([string]$target, [int]$timeoutSec) {
    $waited = 0
    while ($waited -lt $timeoutSec) {
        Start-Sleep -Seconds 2
        $waited += 2
        $status = Query-Psql "SELECT status FROM file_manifest LIMIT 1"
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
        $got = Query-Psql "SELECT status FROM file_manifest LIMIT 1"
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
        $manifestStatus = Query-Psql "SELECT status FROM file_manifest LIMIT 1"
        $done  = Query-Psql "SELECT count(*) FROM ingestion_chunk WHERE state IN ('COMPLETED','FAILED')"
        $total = Query-Psql "SELECT count(*) FROM ingestion_chunk"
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

    # Collect DB-side wall-clock and per-chunk timing
    $metricsSql = @"
SELECT count(*),
       coalesce(sum(records_written),0),
       round(extract(epoch from (max(completed_at) - min(started_at)))::numeric, 2),
       round(avg(extract(epoch from (completed_at - started_at)) * 1000)::numeric, 0)
FROM ingestion_chunk
"@
    $row    = Query-Psql $metricsSql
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
