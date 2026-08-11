# Generates a CUSTOMER + ACCOUNT delivery pair for one biz_date.
#
#   .\run-local\testdata.ps1 -BizDate 2026-08-04
#   .\run-local\testdata.ps1 -BizDate 2026-08-05 -SongSurname Sworth   # day 2: a corrected name
#
# A small fixture shaped to exercise every branch of the customer_name derivation:
#   CUST001  3 accounts  -> fan-out
#   CUST006  2 accounts  -> fan-out
#   CUST007  0 accounts  -> excluded (account_number is in the target PK, so the join is inner)
# and full_name values covering "Dr. " (period+space), "Mr." (no space), "Mrs " (no period),
# a name that merely starts with a title ("Missy"), and accented characters.

param(
    [Parameter(Mandatory = $true)][string]$BizDate,
    [string]$OutDir,
    [string]$SongSurname = "Sworht"
)

if (-not $OutDir) { $OutDir = Join-Path (Split-Path -Parent $PSScriptRoot) "data" }

$D = "|^|"
$stamp = ($BizDate -replace '-', '')       # control-file date, e.g. 20260804

function Write-Pair([string]$base, [string[]]$rows) {
    $dat = Join-Path $OutDir "$base.dat"
    $ctl = Join-Path $OutDir "$base.ctl"
    # LF endings, single trailing newline: the indexer counts records, so a stray blank
    # line would make the control-file count mismatch and fail the delivery.
    [System.IO.File]::WriteAllText($dat, (($rows -join "`n") + "`n"))
    $sha = (Get-FileHash $dat -Algorithm SHA256).Hash.ToLower()
    [System.IO.File]::WriteAllText($ctl, "$stamp|$($rows.Count)|$sha`n")
    Write-Host ("  {0,-34} {1,3} rows  {2}" -f "$base.dat", $rows.Count, $sha.Substring(0, 12))
}

# ── customers: customer_nbr, first, middle, last, full_name, biz_date ────────────
$customers = @(
    @("CUST001", "Ada",   "Byron", "Lovelace",   "Dr. Ada Byron Lovelace"),
    @("CUST002", "Song",  "",      $SongSurname, "Mr.Song'$($SongSurname.ToLower())"),
    @("CUST003", "Missy", "",      "Elliott",    "Missy Elliott"),
    @("CUST004", "Grace", "",      "Hopper",     "Mrs Grace Hopper"),
    # Built from char codes: PowerShell 5.1 reads a BOM-less .ps1 as ANSI, which would
    # double-encode literal accented characters before they ever reach the file.
    @("CUST005", "Zoe",   "",      "Muller",     "Zo$([char]0xEB) M$([char]0xFC)ller"),
    @("CUST006", "Alan",  "M",     "Turing",     "Alan M Turing"),
    @("CUST007", "No",    "",      "Account",    "Mr. No Account")
) | ForEach-Object { ($_ + $BizDate) -join $D }

Write-Pair "customers_$stamp" $customers

# ── accounts: 37 fields, biz_date last ──────────────────────────────────────────
$accountOwners = @(
    @("ACC1001", "CUST001"), @("ACC1002", "CUST001"), @("ACC1003", "CUST001"),
    @("ACC2001", "CUST002"),
    @("ACC3001", "CUST003"),
    @("ACC4001", "CUST004"),
    @("ACC5001", "CUST005"),
    @("ACC6001", "CUST006"), @("ACC6002", "CUST006")
    # CUST007 deliberately has none
)

$accounts = $accountOwners | ForEach-Object {
    (@(
        $_[0], $_[1], "First", "Last", "a@b.com", "555-0100",
        "1 Main St", "", "Springfield", "CA", "12345", "US",
        "CHECKING", "ACTIVE", "USD", "1000.00", "900.00", "5000.00", "1.2500",
        "2020-01-15", "2026-08-01", "", "BR001", "PRD001", "42", "500.00",
        "true", "false", "VERIFIED", "TAX123", "US", "1980-05-20",
        "EMPLOYED", "75000.00", "2026-08-04T02:00:00", "2026-08-04T02:00:00",
        $BizDate
    ) -join $D)
}

Write-Pair "accounts_$stamp" $accounts
Write-Host "`nExpected customer_name rows: 9  (CUST001 x3, CUST006 x2, four x1, CUST007 excluded)"
