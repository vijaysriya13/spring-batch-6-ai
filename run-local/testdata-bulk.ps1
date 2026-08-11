# Generates a larger CUSTOMER + ACCOUNT delivery so several derivation chunks are in flight
# at once and multiple workers genuinely overlap.
#
#   .\run-local\testdata-bulk.ps1 -BizDate 2026-08-07 -Customers 400
#
# The small fixture in testdata.ps1 produces one chunk, which one worker drains before the
# others even poll — enough to prove correctness, not enough to prove concurrency.

param(
    [Parameter(Mandatory = $true)][string]$BizDate,
    [int]$Customers = 400,
    [string]$OutDir
)

if (-not $OutDir) { $OutDir = Join-Path (Split-Path -Parent $PSScriptRoot) "data" }

$D = "|^|"
$stamp = ($BizDate -replace '-', '')

function Write-Pair([string]$base, [System.Collections.Generic.List[string]]$rows) {
    $dat = Join-Path $OutDir "$base.dat"
    $ctl = Join-Path $OutDir "$base.ctl"
    [System.IO.File]::WriteAllText($dat, (($rows -join "`n") + "`n"))
    $sha = (Get-FileHash $dat -Algorithm SHA256).Hash.ToLower()
    [System.IO.File]::WriteAllText($ctl, "$stamp|$($rows.Count)|$sha`n")
    Write-Host ("  {0,-30} {1,5} rows" -f "$base.dat", $rows.Count)
}

$cust = [System.Collections.Generic.List[string]]::new()
$acct = [System.Collections.Generic.List[string]]::new()

for ($i = 1; $i -le $Customers; $i++) {
    $nbr = "CUST{0:D6}" -f $i
    # Every 5th keeps a salutation, so cleansing is exercised across the whole key range
    # rather than only in the first chunk.
    $full = if ($i % 5 -eq 0) { "Mr.Name$i" } else { "Name$i Surname$i" }
    $cust.Add((@($nbr, "First$i", "", "Surname$i", $full, $BizDate) -join $D))

    # Every 10th gets two accounts (fan-out), every 25th gets none (exclusion).
    $n = if ($i % 25 -eq 0) { 0 } elseif ($i % 10 -eq 0) { 2 } else { 1 }
    for ($a = 1; $a -le $n; $a++) {
        $acct.Add((@(
            ("ACC{0:D6}{1}" -f $i, $a), $nbr, "First", "Last", "a@b.com", "555-0100",
            "1 Main St", "", "Springfield", "CA", "12345", "US",
            "CHECKING", "ACTIVE", "USD", "1000.00", "900.00", "5000.00", "1.2500",
            "2020-01-15", "2026-08-01", "", "BR001", "PRD001", "42", "500.00",
            "true", "false", "VERIFIED", "TAX123", "US", "1980-05-20",
            "EMPLOYED", "75000.00", "2026-08-04T02:00:00", "2026-08-04T02:00:00",
            $BizDate) -join $D))
    }
}

Write-Pair "customers_$stamp" $cust
Write-Pair "accounts_$stamp"  $acct
Write-Host "`nExpected customer_name rows: $($acct.Count)"
