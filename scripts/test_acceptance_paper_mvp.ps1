$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "acceptance_paper_mvp.ps1") -TestOnly

$state = [pscustomobject]@{
  qualified_ready_complete = $true
  qualified_ready_elapsed_ms = 3600000
  first_all_ready_ms = 1000
  ready_feed_count = 18
  ready_scope_count = 18
  ready_fx_count = 2
  reference_heartbeat = $true
  opportunity_heartbeat = $true
  ledger_healthy = $true
  funding_calendar_healthy = $true
  time_regressions = 0
  minimum_feed_coverage_bps = 10000
  minimum_scope_coverage_bps = 10000
  minimum_fx_coverage_bps = 10000
  reference_heartbeat_coverage_bps = 10000
  opportunity_heartbeat_coverage_bps = 10000
  maximum_feed_outage_ms = 0
  maximum_fx_outage_ms = 0
  funding_unavailable_count = 0
  queue_overflow_count = 0
  l2_invariant_violation_count = 0
  reconciliation_failure_count = 0
  entry_decision_count = 2
  entry_decision_leg_count = 4
  entry_evidence_integrity_ok = $true
  no_synthetic_facts = $true
  no_real_execution = $true
  clock_healthy = $false
  clock_source_count = 0
  clock_local_minus_utc_ns = $null
  clock_uncertainty_ns = $null
  clock_refresh_failures = 0
  clock_discontinuity_count = 0
}
$report = [pscustomobject]@{
  account_cash_equation_ok = $true
  reconciliation = "PASS"
}

$failedForClock = $false
try {
  Test-PaperAcceptanceState -State $state -Report $report -Phase "public_smoke"
} catch {
  $failedForClock = $_.Exception.Message -match "clock gate failed"
}
if (-not $failedForClock) {
  throw "an otherwise-valid smoke state with unhealthy clock evidence must fail"
}
$state.clock_healthy = $true
$state.clock_source_count = 2
$state.clock_local_minus_utc_ns = 0
$state.clock_uncertainty_ns = 1000
$report = [pscustomobject]@{
  account_cash_equation_ok = $true
  reconciliation = "PASS"
  unresolved_trade_count = 0
  pending_intent_count = 0
  active_mutex_count = 0
  reference_mode = "zero"
  venue_latency_ms = [pscustomobject]@{
    hyperliquid_xyz = 50
    grvt = 50
    lighter_standard = 300
  }
  entry_decision_count = 2
  entry_decision_leg_count = 4
  entry_evidence_integrity_ok = $true
  actual_account_pnl_status = "UnavailablePublicDataOnly"
}
Test-PaperAcceptanceState -State $state -Report $report -Phase "public_smoke"

foreach ($case in @(
  [pscustomobject]@{ Name = "reference mode"; Mutate = { $report.reference_mode = "adaptive" }; Restore = { $report.reference_mode = "zero" } },
  [pscustomobject]@{ Name = "Lighter latency"; Mutate = { $report.venue_latency_ms.lighter_standard = 50 }; Restore = { $report.venue_latency_ms.lighter_standard = 300 } },
  [pscustomobject]@{ Name = "decision row count"; Mutate = { $report.entry_decision_count = 1 }; Restore = { $report.entry_decision_count = 2 } },
  [pscustomobject]@{ Name = "decision leg row count"; Mutate = { $report.entry_decision_leg_count = 3 }; Restore = { $report.entry_decision_leg_count = 4 } },
  [pscustomobject]@{ Name = "entry evidence integrity"; Mutate = { $report.entry_evidence_integrity_ok = $false }; Restore = { $report.entry_evidence_integrity_ok = $true } }
)) {
  & $case.Mutate
  $rejected = $false
  try {
    Test-PaperAcceptanceState -State $state -Report $report -Phase "public_smoke"
  } catch {
    $rejected = $_.Exception.Message -match "execution model evidence failed"
  }
  & $case.Restore
  if (-not $rejected) {
    throw "acceptance must reject invalid $($case.Name) evidence"
  }
}
$scanRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("perps-arb-paper-scan-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $scanRoot | Out-Null
$missingScanSource = Join-Path $scanRoot "missing-source"
try {
  Assert-ScanSourcesExist -Paths @($scanRoot)
  $missingSourceRejected = $false
  try {
    Assert-ScanSourcesExist -Paths @($scanRoot, $missingScanSource)
  } catch {
    $missingSourceRejected =
      $_.Exception.Message -match "paper MVP synthetic scan source missing" -and
      $_.Exception.Message.Contains($missingScanSource)
  }
  if (-not $missingSourceRejected) {
    throw "paper MVP synthetic scan must reject a missing configured source"
  }
} finally {
  Remove-Item -LiteralPath $scanRoot -Recurse -Force
}
Write-Host "paper MVP acceptance clock gate test PASS"

function Read-NativeGateManifest {
  param([Parameter(Mandatory=$true)][string]$EvidencePath)
  $path = Join-Path $EvidencePath "native-gates.json"
  if (-not (Test-Path -LiteralPath $path)) {
    throw "native gate manifest was not written: $path"
  }
  return Get-Content -Raw -Encoding UTF8 -LiteralPath $path | ConvertFrom-Json
}

function Assert-NativeGateField {
  param(
    [Parameter(Mandatory=$true)]$Gate,
    [Parameter(Mandatory=$true)][string]$Name
  )
  if ($null -eq $Gate.$Name -or [string]::IsNullOrWhiteSpace([string]$Gate.$Name)) {
    throw "native gate field is missing or empty: $Name"
  }
}

function Assert-NoNativeGateTemporaryFiles {
  param([Parameter(Mandatory=$true)][string]$EvidencePath)
  $temporaryPaths = @(Get-ChildItem -LiteralPath $EvidencePath -File -ErrorAction SilentlyContinue |
      Where-Object { $_.Name -match "^native-gates\.json\..*\.(tmp|bak)$" })
  if ($temporaryPaths.Count -ne 0) {
    throw "completed native gate manifest writes must not leave temporary files behind"
  }
}

function Assert-NoUtf8Bom {
  param([Parameter(Mandatory=$true)][string]$Path)
  $bytes = [System.IO.File]::ReadAllBytes($Path)
  if ($bytes.Length -ge 3 -and $bytes[0] -eq 239 -and $bytes[1] -eq 187 -and $bytes[2] -eq 191) {
    throw "native gate evidence must be UTF-8 without a BOM: $Path"
  }
}

$evidenceRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("perps-arb-native-gates-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $evidenceRoot | Out-Null
$EvidenceDir = $evidenceRoot
try {
  Invoke-NativeGate "success child" "powershell" @(
    "-NoProfile", "-Command",
    "[Console]::Out.WriteLine('native stdout'); [Console]::Error.WriteLine('native stderr'); exit 0"
  )
  $manifest = Read-NativeGateManifest -EvidencePath $evidenceRoot
  if ($manifest.schema_version -ne 1 -or
      [string]::IsNullOrWhiteSpace([string]$manifest.generated_at_utc) -or
      $manifest.evidence_dir -ne $evidenceRoot -or $manifest.gates.Count -ne 1) {
    throw "successful native gate did not create the expected root manifest"
  }
  Assert-NoNativeGateTemporaryFiles -EvidencePath $evidenceRoot
  Assert-NoUtf8Bom -Path (Join-Path $evidenceRoot "native-gates.json")
  $successGate = $manifest.gates[0]
  foreach ($field in @(
    "id", "label", "command", "working_directory", "log_path", "started_at_utc", "finished_at_utc", "duration_ms", "status"
  )) {
    Assert-NativeGateField -Gate $successGate -Name $field
  }
  if ($successGate.status -ne "PASS" -or $successGate.exit_code -ne 0) {
    throw "successful native gate must be persisted as PASS with exit code zero"
  }
  $successLog = Join-Path $evidenceRoot $successGate.log_path
  Assert-NoUtf8Bom -Path $successLog
  $successLogText = Get-Content -Raw -Encoding UTF8 -LiteralPath $successLog
  if (-not $successLogText.Contains("native stdout") -or -not $successLogText.Contains("native stderr")) {
    throw "combined native gate log must preserve stdout and stderr"
  }
  if ($null -ne $successGate.test_summaries -or $null -ne $successGate.test_summary_totals) {
    throw "a normal gate without cargo summaries must not invent zero-valued summary fields"
  }

  $failed = $false
  try {
    Invoke-NativeGate "failure child" "powershell" @(
      "-NoProfile", "-Command",
      "[Console]::Out.WriteLine('failure stdout'); [Console]::Error.WriteLine('failure stderr'); exit 23"
    )
  } catch {
    $failed = $_.Exception.Message -match "exit code 23"
  }
  if (-not $failed) {
    throw "non-zero native gate must throw after persisting evidence"
  }
  $manifest = Read-NativeGateManifest -EvidencePath $evidenceRoot
  $failureGate = $manifest.gates[1]
  if ($failureGate.status -ne "FAIL" -or $failureGate.exit_code -ne 23) {
    throw "failing native gate must be persisted as FAIL with its exact exit code"
  }
  Assert-NoNativeGateTemporaryFiles -EvidencePath $evidenceRoot
  $failureLogText = Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $evidenceRoot $failureGate.log_path)
  if (-not $failureLogText.Contains("failure stdout") -or -not $failureLogText.Contains("failure stderr")) {
    throw "failing native gate log must be persisted before throwing"
  }
  $failureJson = Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $evidenceRoot "failure.json") | ConvertFrom-Json
  foreach ($field in @("status", "gate", "exit_code", "at_utc", "evidence_dir", "message", "error_kind", "native_gates_path")) {
    Assert-NativeGateField -Gate $failureJson -Name $field
  }
  if ($failureJson.exit_code -ne 23 -or $failureJson.native_gates_path -ne "native-gates.json") {
    throw "failure artifact must preserve old fields and add the native gate pointer"
  }

  $invocationFailed = $false
  try {
    Invoke-NativeGate "missing child" "perps-arb-command-that-does-not-exist" @()
  } catch {
    $invocationFailed = $_.Exception.Message -match "failed to invoke"
  }
  if (-not $invocationFailed) {
    throw "a missing native command must throw after recording an invocation failure"
  }
  $manifest = Read-NativeGateManifest -EvidencePath $evidenceRoot
  $invocationGate = $manifest.gates[2]
  if ($invocationGate.status -ne "FAIL" -or $null -eq $invocationGate.invocation_error -or $null -ne $invocationGate.exit_code) {
    throw "invocation errors must be terminal failures without an invented exit code"
  }
  Assert-NoNativeGateTemporaryFiles -EvidencePath $evidenceRoot
  $invocationLog = Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $evidenceRoot $invocationGate.log_path)
  if (-not $invocationLog.Contains("native command was not found")) {
    throw "invocation error details must be persisted in the gate log"
  }

  Invoke-NativeGate "cargo summaries" "powershell" @(
    "-NoProfile", "-Command",
    "Write-Output 'test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; 3 filtered out; finished in 0.01s'; Write-Output 'test result: FAILED. 4 passed; 5 failed; 6 ignored; 7 measured; 8 filtered out; finished in 0.02s'; exit 0"
  )
  $manifest = Read-NativeGateManifest -EvidencePath $evidenceRoot
  $cargoGate = $manifest.gates[3]
  if ($cargoGate.test_summaries.Count -ne 2) {
    throw "cargo-like output must preserve every test result summary"
  }
  $aggregate = $cargoGate.test_summary_totals
  if ($aggregate.passed -ne 6 -or $aggregate.failed -ne 5 -or $aggregate.ignored -ne 7 -or $aggregate.measured -ne 7 -or $aggregate.filtered -ne 11) {
    throw "cargo test summary totals must be computed from all matched summaries"
  }

  Invoke-NativeGate "expected no match" "powershell" @("-NoProfile", "-Command", "exit 1") -SuccessExitCodes @(1)
  $manifest = Read-NativeGateManifest -EvidencePath $evidenceRoot
  $noMatchGate = $manifest.gates[4]
  if ($noMatchGate.status -ne "PASS" -or $noMatchGate.exit_code -ne 1) {
    throw "an explicitly allowed no-match exit code must be recorded as PASS"
  }

  $unexpectedExitFailed = $false
  try {
    Invoke-NativeGate "unexpected match" "powershell" @("-NoProfile", "-Command", "exit 0") -SuccessExitCodes @(1)
  } catch {
    $unexpectedExitFailed = $_.Exception.Message -match "exit code 0"
  }
  if (-not $unexpectedExitFailed) {
    throw "a gate must not treat an unlisted exit code as PASS"
  }

  $acceptanceScript = Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $PSScriptRoot "acceptance_paper_mvp.ps1")
  if ($acceptanceScript -match "\$syntheticHits\s*=\s*&\s+rg") {
    throw "synthetic path scan must be executed through Invoke-NativeGate"
  }

  $env:N29_EVIDENCE_ROOT = $evidenceRoot
  $env:N29_GATE_LABEL = "running manifest probe"
  $env:N29_GATE_STATUS = "RUNNING"
  try {
    Invoke-NativeGate "running manifest probe" "powershell" @(
      "-NoProfile", "-Command",
      '$path = Join-Path $env:N29_EVIDENCE_ROOT native-gates.json; $manifest = Get-Content -Raw -Encoding UTF8 $path | ConvertFrom-Json; $gate = @($manifest.gates)[-1]; if ($gate.label -eq $env:N29_GATE_LABEL -and $gate.status -eq $env:N29_GATE_STATUS) { exit 0 }; exit 31'
    )
  } finally {
    Remove-Item Env:N29_EVIDENCE_ROOT -ErrorAction SilentlyContinue
    Remove-Item Env:N29_GATE_LABEL -ErrorAction SilentlyContinue
    Remove-Item Env:N29_GATE_STATUS -ErrorAction SilentlyContinue
  }
  $manifest = Read-NativeGateManifest -EvidencePath $evidenceRoot
  $runningProbe = $manifest.gates[6]
  if ($runningProbe.status -ne "PASS") {
    throw "a gate seen as RUNNING by its child must reach PASS after the child exits zero"
  }
  Assert-NoNativeGateTemporaryFiles -EvidencePath $evidenceRoot
} finally {
  Remove-Item -LiteralPath $evidenceRoot -Recurse -Force -ErrorAction SilentlyContinue
}
Write-Host "paper MVP native gate evidence test PASS"
