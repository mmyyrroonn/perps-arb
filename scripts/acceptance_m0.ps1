# scripts/acceptance_m0.ps1
# V7 acceptance gate: fmt, clippy, tests, no-live scan,
# m0_smoke + multi_event fixture ingest→derived→replay→report with content asserts.
#
# Note: cargo writes progress to stderr; do not use $ErrorActionPreference=Stop
# around cargo invocations (NativeCommandError aborts even when exit code is 0).
$ErrorActionPreference = "Continue"
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

function Assert-Contains {
  param(
    [string]$Haystack,
    [string]$Needle,
    [string]$Label
  )
  if ($Haystack -notlike "*$Needle*") {
    Write-Host "ASSERT FAIL ($Label): expected to contain '$Needle'"
    Write-Host "--- output ---"
    Write-Host $Haystack
    exit 1
  }
}

function Assert-Match {
  param(
    [string]$Haystack,
    [string]$Pattern,
    [string]$Label
  )
  if ($Haystack -notmatch $Pattern) {
    Write-Host "ASSERT FAIL ($Label): expected match /$Pattern/"
    Write-Host "--- output ---"
    Write-Host $Haystack
    exit 1
  }
}

function Assert-FileNonEmpty {
  param(
    [string]$Path,
    [string]$Label
  )
  if (-not (Test-Path $Path)) {
    Write-Host "ASSERT FAIL ($Label): missing file $Path"
    exit 1
  }
  $len = (Get-Item $Path).Length
  if ($len -le 0) {
    Write-Host "ASSERT FAIL ($Label): empty file $Path"
    exit 1
  }
}

function Invoke-CargoCapture {
  param(
    [Parameter(Mandatory = $true)]
    [string[]]$CargoArgs,
    [string]$Label
  )
  # Use cmd redirection so PowerShell does not promote stderr progress to errors.
  $tmp = [System.IO.Path]::GetTempFileName()
  try {
    $argLine = ($CargoArgs | ForEach-Object {
        if ($_ -match '[\s"]') { '"' + ($_ -replace '"', '\"') + '"' } else { $_ }
      }) -join ' '
    cmd /c "cargo $argLine > `"$tmp`" 2>&1"
    $ec = $LASTEXITCODE
    $out = Get-Content -Raw -Encoding utf8 $tmp
    if ($null -eq $out) { $out = "" }
    Write-Host $out
    if ($ec -ne 0) {
      Write-Host "COMMAND FAIL ($Label): exit=$ec"
      exit $ec
    }
    return $out
  } finally {
    Remove-Item -Force -ErrorAction SilentlyContinue $tmp
  }
}

Write-Host "== cargo fmt --check =="
cargo fmt --check
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "== cargo clippy (workspace, -D warnings) =="
cargo clippy --workspace --all-targets -- -D warnings
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "== cargo test --workspace =="
cargo test --workspace
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "== no_live_scan =="
powershell -NoProfile -File scripts/no_live_scan.ps1
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# ---------------------------------------------------------------------------
# m0_smoke: single fixture_root → replay + report content asserts
# ---------------------------------------------------------------------------
$Smoke = "fixtures/synthetic/m0_smoke"
$SmokeExpectHash = "88649ba86f9b4b1782f91e735067e4840416087dad642e645b06fafb409b0803"

if (-not (Test-Path $Smoke)) {
  Write-Host "missing $Smoke — generate with:"
  Write-Host "  cargo run -p app-monitor -- --config config --data $Smoke --fixture"
  exit 1
}

Write-Host "== perps-replay smoke ($Smoke) =="
$smokeReplayOut = Invoke-CargoCapture -Label "m0_smoke replay" -CargoArgs @(
  "run", "-p", "app-replay", "--",
  "--data", $Smoke,
  "--expect-hash", $SmokeExpectHash
)
Assert-Contains $smokeReplayOut "expect-hash ok" "m0_smoke expect-hash"
Assert-Contains $smokeReplayOut "semantic_hash=$SmokeExpectHash" "m0_smoke semantic_hash"
Assert-Match $smokeReplayOut "records_replayed=\d+" "m0_smoke records_replayed"
Assert-Match $smokeReplayOut "stage_batches=\d+" "m0_smoke stage_batches"
Assert-Contains $smokeReplayOut "structural_config_hash=" "m0_smoke structural_config_hash"

Write-Host "== perps-report smoke ($Smoke, 2026-07-13) =="
$reportOutDir = "reports"
$smokeReportOut = Invoke-CargoCapture -Label "m0_smoke report" -CargoArgs @(
  "run", "-p", "app-report", "--",
  "--data", $Smoke,
  "--date", "2026-07-13",
  "--output", $reportOutDir
)
Assert-Contains $smokeReportOut "perps-report ok" "m0_smoke report ok"
Assert-Contains $smokeReportOut "date=2026-07-13" "m0_smoke report date"
Assert-Contains $smokeReportOut "tz=Asia/Shanghai" "m0_smoke report tz"

$smokeSummary = Join-Path $reportOutDir "2026-07-13\summary.md"
$smokeCsv = Join-Path $reportOutDir "2026-07-13\opportunities.csv"
$smokeHealth = Join-Path $reportOutDir "2026-07-13\venue_health.csv"
$smokeSim = Join-Path $reportOutDir "2026-07-13\simulation.json"
$smokeManifest = Join-Path $reportOutDir "2026-07-13\run_manifest.json"
Assert-FileNonEmpty $smokeSummary "m0_smoke summary.md"
Assert-FileNonEmpty $smokeCsv "m0_smoke opportunities.csv"
Assert-FileNonEmpty $smokeHealth "m0_smoke venue_health.csv"
Assert-FileNonEmpty $smokeSim "m0_smoke simulation.json"
Assert-FileNonEmpty $smokeManifest "m0_smoke run_manifest.json"

$summaryText = Get-Content $smokeSummary -Raw -Encoding utf8
Assert-Contains $summaryText "Data Insufficient" "m0_smoke summary conclusion"
Assert-Contains $summaryText "taker_taker_l2_v1" "m0_smoke cost model"
$manifestText = Get-Content $smokeManifest -Raw -Encoding utf8
Assert-Contains $manifestText "Asia/Shanghai" "m0_smoke manifest tz"
Assert-Contains $manifestText "Data Insufficient" "m0_smoke manifest conclusion"

# ---------------------------------------------------------------------------
# multi_event: multi-record raw → independent derived.replay → report content
# ---------------------------------------------------------------------------
$Multi = "fixtures/synthetic/multi_event"
$MultiExpectHash = "f7143cec1b30ebb244b2a77382314d3039996abda24cb05b34a726931831c5a8"
$MultiStructural = "a0e01b239ab0215a1e5c997394c24c12caa62ed83c9e8ff35624546dfa337987"
$MultiMinRecords = 10
$MultiMinBatches = 70

if (-not (Test-Path (Join-Path $Multi "raw\segment_000000.raw"))) {
  Write-Host "missing $Multi/raw — multi_event fixture incomplete"
  exit 1
}

Write-Host "== perps-replay multi_event ($Multi) =="
$multiReplayOut = Invoke-CargoCapture -Label "multi_event replay" -CargoArgs @(
  "run", "-p", "app-replay", "--",
  "--data", $Multi,
  "--expect-hash", $MultiExpectHash
)
Assert-Contains $multiReplayOut "expect-hash ok" "multi_event expect-hash"
Assert-Contains $multiReplayOut "semantic_hash=$MultiExpectHash" "multi_event semantic_hash"
Assert-Contains $multiReplayOut "structural_config_hash=$MultiStructural" "multi_event structural"
Assert-Contains $multiReplayOut "raw_last_valid_seq=$MultiMinRecords" "multi_event last_seq"
Assert-Match $multiReplayOut "records_replayed=(\d+)" "multi_event records_replayed"
if ($multiReplayOut -match "records_replayed=(\d+)") {
  $nRec = [int]$Matches[1]
  if ($nRec -lt $MultiMinRecords) {
    Write-Host "ASSERT FAIL (multi_event records): got $nRec < $MultiMinRecords"
    exit 1
  }
}
Assert-Match $multiReplayOut "stage_batches=(\d+)" "multi_event stage_batches"
if ($multiReplayOut -match "stage_batches=(\d+)") {
  $nBatch = [int]$Matches[1]
  if ($nBatch -lt $MultiMinBatches) {
    Write-Host "ASSERT FAIL (multi_event batches): got $nBatch < $MultiMinBatches"
    exit 1
  }
}

$replayDb = Join-Path $Multi "derived.replay.db"
Assert-FileNonEmpty $replayDb "multi_event derived.replay.db"
Assert-FileNonEmpty (Join-Path $Multi "semantic_hash.hex") "multi_event semantic_hash.hex"
$hexOnDisk = (Get-Content (Join-Path $Multi "semantic_hash.hex") -Raw).Trim()
if ($hexOnDisk -ne $MultiExpectHash) {
  Write-Host "ASSERT FAIL (multi_event semantic_hash.hex): got $hexOnDisk"
  exit 1
}

# Report projects from derived.db — stage independent replay DB as derived.db for this gate.
$derivedDb = Join-Path $Multi "derived.db"
Copy-Item -Force $replayDb $derivedDb
Assert-FileNonEmpty $derivedDb "multi_event derived.db (from replay)"

Write-Host "== perps-report multi_event ($Multi, 2026-07-13) =="
$multiReportRoot = "reports\v7_multi_event"
New-Item -ItemType Directory -Force -Path $multiReportRoot | Out-Null
$multiReportOut = Invoke-CargoCapture -Label "multi_event report" -CargoArgs @(
  "run", "-p", "app-report", "--",
  "--data", $Multi,
  "--date", "2026-07-13",
  "--output", $multiReportRoot
)
Assert-Contains $multiReportOut "perps-report ok" "multi_event report ok"
Assert-Contains $multiReportOut "date=2026-07-13" "multi_event report date"

$meSummary = Join-Path $multiReportRoot "2026-07-13\summary.md"
$meCsv = Join-Path $multiReportRoot "2026-07-13\opportunities.csv"
$meHealth = Join-Path $multiReportRoot "2026-07-13\venue_health.csv"
$meSim = Join-Path $multiReportRoot "2026-07-13\simulation.json"
$meManifest = Join-Path $multiReportRoot "2026-07-13\run_manifest.json"
$meChains = Join-Path $multiReportRoot "2026-07-13\cross_boundary_chains.json"
Assert-FileNonEmpty $meSummary "multi_event summary.md"
Assert-FileNonEmpty $meCsv "multi_event opportunities.csv"
Assert-FileNonEmpty $meHealth "multi_event venue_health.csv"
Assert-FileNonEmpty $meSim "multi_event simulation.json"
Assert-FileNonEmpty $meManifest "multi_event run_manifest.json"
Assert-FileNonEmpty $meChains "multi_event cross_boundary_chains.json"

$meSummaryText = Get-Content $meSummary -Raw -Encoding utf8
# Content asserts: real projected fields, not blank scaffold.
if ($meSummaryText -notmatch "Data Insufficient|No Opportunity|Monitor Unhealthy|Candidate For Paper") {
  Write-Host "ASSERT FAIL (multi_event summary): missing conclusion enum"
  exit 1
}
Assert-Contains $meSummaryText "taker_taker_l2_v1" "multi_event cost model in summary"
Assert-Contains $meSummaryText "M1" "multi_event M1 section"

$meSimText = Get-Content $meSim -Raw -Encoding utf8
Assert-Contains $meSimText "cost_model_version" "multi_event sim json cost model"
Assert-Contains $meSimText "taker_taker_l2_v1" "multi_event sim cost version value"

$meManifestText = Get-Content $meManifest -Raw -Encoding utf8
Assert-Contains $meManifestText "Asia/Shanghai" "multi_event manifest tz"
Assert-Contains $meManifestText "report_date_shanghai" "multi_event manifest date field"

$meHealthText = Get-Content $meHealth -Raw -Encoding utf8
# Core venues should appear in projected health when multi_event books/health present.
$coreHit = 0
foreach ($v in @("hyperliquid", "lighter", "grvt")) {
  if ($meHealthText -match $v) { $coreHit++ }
}
if ($coreHit -lt 1) {
  Write-Host "ASSERT FAIL (multi_event venue_health): expected at least one core venue name"
  Write-Host $meHealthText
  exit 1
}

Write-Host "V7/M0 acceptance scripts finished (m0_smoke + multi_event content asserts OK)"
exit 0
