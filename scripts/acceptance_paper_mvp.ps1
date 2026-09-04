param(
  [switch]$OfflineOnly,
  [int]$SmokeMinutes = 10,
  [int]$QualifiedMinutes = 60,
  [string]$OutputRoot = "artifacts/paper-mvp-acceptance",
  [switch]$TestOnly
)

$ErrorActionPreference = "Stop"

function Assert-CleanWorktree {
  $currentDirty = @(& git status --porcelain)
  if ($LASTEXITCODE -ne 0) { throw "git status failed" }
  if ($currentDirty.Count -ne 0) {
    $currentDirty | Set-Content -Encoding UTF8 (Join-Path $EvidenceDir "dirty-worktree.txt")
    throw "source tree changed during acceptance; provenance is invalid"
  }
}

function Write-Utf8NoBomFile {
  param(
    [Parameter(Mandatory=$true)][string]$Path,
    [Parameter(Mandatory=$true)][AllowEmptyString()][string]$Content
  )
  [System.IO.File]::WriteAllText($Path, $Content, [System.Text.UTF8Encoding]::new($false))
}

function Initialize-NativeGateEvidence {
  if ($script:NativeGateEvidenceDir -eq $EvidenceDir -and $null -ne $script:NativeGateManifest) {
    return
  }
  $gatesDir = Join-Path $EvidenceDir "gates"
  New-Item -ItemType Directory -Force -Path $gatesDir | Out-Null
  $script:NativeGateEvidenceDir = $EvidenceDir
  $script:NativeGateManifest = [ordered]@{
    schema_version = 1
    evidence_dir = $EvidenceDir
    generated_at_utc = [DateTimeOffset]::UtcNow.ToString("o")
    gates = @()
  }
  Save-NativeGateManifest
}

function Save-NativeGateManifest {
  $manifestPath = Join-Path $EvidenceDir "native-gates.json"
  $tempPath = Join-Path $EvidenceDir ("native-gates.json.{0}.tmp" -f [Guid]::NewGuid().ToString("N"))
  $backupPath = Join-Path $EvidenceDir ("native-gates.json.{0}.bak" -f [Guid]::NewGuid().ToString("N"))
  $json = $script:NativeGateManifest | ConvertTo-Json -Depth 8
  try {
    Write-Utf8NoBomFile -Path $tempPath -Content $json
    if (Test-Path -LiteralPath $manifestPath) {
      [System.IO.File]::Replace($tempPath, $manifestPath, $backupPath)
    } else {
      [System.IO.File]::Move($tempPath, $manifestPath)
    }
  } finally {
    if (Test-Path -LiteralPath $tempPath) {
      Remove-Item -LiteralPath $tempPath -Force
    }
    if (Test-Path -LiteralPath $backupPath) {
      Remove-Item -LiteralPath $backupPath -Force
    }
  }
}

function ConvertTo-NativeGateId {
  param([Parameter(Mandatory=$true)][string]$Label, [Parameter(Mandatory=$true)][int]$Sequence)
  $slug = ($Label.ToLowerInvariant() -replace "[^a-z0-9]+", "-").Trim("-")
  if ([string]::IsNullOrWhiteSpace($slug)) { $slug = "gate" }
  return "gate-{0:D3}-{1}" -f $Sequence, $slug
}

function Get-CargoTestSummaries {
  param([Parameter(Mandatory=$true)][string]$LogPath)
  $pattern = [regex]"test result:\s*(?<result>ok|FAILED)\.\s*(?<passed>\d+) passed;\s*(?<failed>\d+) failed;\s*(?<ignored>\d+) ignored;\s*(?<measured>\d+) measured;\s*(?<filtered>\d+) filtered out;"
  $summaries = @()
  foreach ($line in [System.IO.File]::ReadLines($LogPath)) {
    $match = $pattern.Match($line)
    if ($match.Success) {
      $summaries += [ordered]@{
        result = $match.Groups["result"].Value
        passed = [int]$match.Groups["passed"].Value
        failed = [int]$match.Groups["failed"].Value
        ignored = [int]$match.Groups["ignored"].Value
        measured = [int]$match.Groups["measured"].Value
        filtered = [int]$match.Groups["filtered"].Value
        line = $line
      }
    }
  }
  return ,@($summaries)
}

function Add-NativeGateFailure {
  param(
    [Parameter(Mandatory=$true)][string]$Label,
    [Nullable[int]]$ExitCode,
    [Parameter(Mandatory=$true)][string]$Message,
    [Parameter(Mandatory=$true)][string]$ErrorKind
  )
  $failure = [ordered]@{
    status = "FAIL"
    gate = $Label
    exit_code = $ExitCode
    at_utc = [DateTimeOffset]::UtcNow.ToString("o")
    evidence_dir = $EvidenceDir
    message = $Message
    error_kind = $ErrorKind
    native_gates_path = "native-gates.json"
  }
  $failure | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 (Join-Path $EvidenceDir "failure.json")
}

function Invoke-NativeGate {
  param(
    [string]$Label,
    [string]$Command,
    [string[]]$Arguments,
    [int[]]$SuccessExitCodes = @(0)
  )
  Write-Host "== $Label =="
  Initialize-NativeGateEvidence
  $sequence = @($script:NativeGateManifest.gates).Count + 1
  $id = ConvertTo-NativeGateId -Label $Label -Sequence $sequence
  $relativeLogPath = "gates/{0:D3}-{1}.log" -f $sequence, $id
  $logPath = Join-Path $EvidenceDir ($relativeLogPath -replace "/", [System.IO.Path]::DirectorySeparatorChar)
  Write-Utf8NoBomFile -Path $logPath -Content ""
  $started = [DateTimeOffset]::UtcNow
  $gate = [ordered]@{
    id = $id
    label = $Label
    command = $Command
    arguments = @($Arguments)
    working_directory = (Get-Location).Path
    log_path = $relativeLogPath
    started_at_utc = $started.ToString("o")
    finished_at_utc = $null
    duration_ms = $null
    status = "RUNNING"
    exit_code = $null
    invocation_error = $null
    success_exit_codes = @($SuccessExitCodes)
  }
  $script:NativeGateManifest.gates += $gate
  Save-NativeGateManifest

  $exitCode = $null
  $invocationError = $null
  $previousErrorActionPreference = $ErrorActionPreference
  $writer = New-Object System.IO.StreamWriter($logPath, $false, [System.Text.UTF8Encoding]::new($false))
  try {
    $ErrorActionPreference = "Continue"
    $commandInfo = Get-Command -Name $Command -ErrorAction SilentlyContinue
    if ($null -eq $commandInfo -or $commandInfo.CommandType -notin @("Application", "ExternalScript")) {
      $invocationError = "native command was not found: $Command"
    } else {
      try {
        & $Command @Arguments 2>&1 | ForEach-Object {
          $line = [string]$_
          $writer.WriteLine($line)
          $writer.Flush()
          Write-Host $line
        }
        $exitCode = $LASTEXITCODE
      } catch {
        $invocationError = $_.Exception.Message
        $writer.WriteLine($invocationError)
        $writer.Flush()
        Write-Host $invocationError
      }
    }
  } finally {
    if ($null -ne $writer) {
      if ($null -ne $invocationError) {
        $writer.WriteLine("invocation_error: $invocationError")
      }
      $writer.Flush()
      $writer.Dispose()
    }
    $ErrorActionPreference = $previousErrorActionPreference
  }

  $summaries = Get-CargoTestSummaries -LogPath $logPath
  if ($summaries.Count -gt 0) {
    $gate.test_summaries = @($summaries)
    $totals = [ordered]@{ passed = 0; failed = 0; ignored = 0; measured = 0; filtered = 0 }
    foreach ($summary in $summaries) {
      $totals.passed += [int]$summary.passed
      $totals.failed += [int]$summary.failed
      $totals.ignored += [int]$summary.ignored
      $totals.measured += [int]$summary.measured
      $totals.filtered += [int]$summary.filtered
    }
    $gate.test_summary_totals = $totals
  }
  $gate.finished_at_utc = [DateTimeOffset]::UtcNow.ToString("o")
  $gate.duration_ms = [int64][Math]::Round(([DateTimeOffset]::UtcNow - $started).TotalMilliseconds)
  $gate.exit_code = $exitCode
  $gate.invocation_error = $invocationError
  if ($null -ne $invocationError) {
    $gate.status = "FAIL"
    Save-NativeGateManifest
    Add-NativeGateFailure -Label $Label -ExitCode $null -Message $invocationError -ErrorKind "NativeInvocationError"
    throw "$Label failed to invoke: $invocationError"
  }
  if ($SuccessExitCodes -notcontains $exitCode) {
    $gate.status = "FAIL"
    Save-NativeGateManifest
    $message = "$Label failed with exit code $exitCode"
    Add-NativeGateFailure -Label $Label -ExitCode $exitCode -Message $message -ErrorKind "NativeExitCode"
    throw $message
  }
  $gate.status = "PASS"
  Save-NativeGateManifest
}

function Write-Provenance {
  param([string]$ReportDir)
  $config = Join-Path $RepoRoot "config/paper_mvp.toml"
  $binaries = @()
  foreach ($name in @("perps-monitor.exe", "perps-replay.exe", "perps-report.exe")) {
    $path = Join-Path $RepoRoot ("target/release/" + $name)
    if (-not (Test-Path $path)) { throw "missing release binary: $path" }
    $binaries += [ordered]@{
      path = (Resolve-Path $path).Path
      sha256 = (Get-FileHash -Algorithm SHA256 $path).Hash.ToLowerInvariant()
    }
  }
  $reportPaths = @()
  if ($ReportDir) {
    $reportPaths = @("paper-run.md", "paper-run.csv", "paper-run.json") |
      ForEach-Object { Join-Path $ReportDir $_ }
  }
  $manifest = [ordered]@{
    generated_at_utc = [DateTimeOffset]::UtcNow.ToString("o")
    git_sha = $GitSha
    git_tree = $GitTree
    branch = (& git branch --show-current).Trim()
    binaries = $binaries
    config = (Resolve-Path $config).Path
    config_sha256 = (Get-FileHash -Algorithm SHA256 $config).Hash.ToLowerInvariant()
    capability_scan = "PASS"
    report_paths = $reportPaths
  }
  $manifest | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 (Join-Path $EvidenceDir "provenance.json")
}

function Test-PaperAcceptanceState {
  param(
    [Parameter(Mandatory=$true)]$State,
    [Parameter(Mandatory=$true)]$Report,
    [Parameter(Mandatory=$true)][string]$Phase
  )
  if (-not $State.clock_healthy -or
      $State.clock_source_count -lt 2 -or
      $null -eq $State.clock_local_minus_utc_ns -or
      $null -eq $State.clock_uncertainty_ns -or
      $State.clock_refresh_failures -ne 0 -or
      $State.clock_discontinuity_count -ne 0) {
    throw "$Phase clock gate failed: healthy consensus, offset, uncertainty, and zero refresh/discontinuity failures are required"
  }
  if ($Report.reference_mode -ne "zero" -or
      $Report.venue_latency_ms.hyperliquid_xyz -ne 50 -or
      $Report.venue_latency_ms.grvt -ne 50 -or
      $Report.venue_latency_ms.lighter_standard -ne 300 -or
      $Report.entry_decision_count -ne $State.entry_decision_count -or
      $Report.entry_decision_leg_count -ne $State.entry_decision_leg_count -or
      $Report.entry_decision_leg_count -ne (2 * $Report.entry_decision_count) -or
      -not $Report.entry_evidence_integrity_ok -or
      -not $State.entry_evidence_integrity_ok -or
      $Report.actual_account_pnl_status -ne "UnavailablePublicDataOnly" -or
      $Report.unresolved_trade_count -ne 0 -or
      $Report.pending_intent_count -ne 0 -or
      $Report.active_mutex_count -ne 0) {
    throw "$Phase execution model evidence failed: zero reference, 50/50/300ms latency, complete decision/leg evidence, public-only account PnL, and resolved exposure are required"
  }
  if ($Phase -eq "public_smoke") {
    if (-not $State.qualified_ready_complete -or
        $null -eq $State.first_all_ready_ms -or $State.first_all_ready_ms -gt 300000 -or
        $State.ready_feed_count -ne 18 -or $State.ready_scope_count -ne 18 -or $State.ready_fx_count -ne 2 -or
        -not $State.reference_heartbeat -or -not $State.opportunity_heartbeat -or -not $State.ledger_healthy -or
        $State.time_regressions -ne 0 -or
        $State.minimum_feed_coverage_bps -lt 9500 -or $State.minimum_scope_coverage_bps -lt 9500 -or
        $State.minimum_fx_coverage_bps -lt 9900 -or $State.reference_heartbeat_coverage_bps -lt 9500 -or
        $State.opportunity_heartbeat_coverage_bps -lt 9500 -or
        $State.maximum_feed_outage_ms -gt 60000 -or $State.maximum_fx_outage_ms -gt 60000 -or
        -not $State.funding_calendar_healthy -or $State.funding_unavailable_count -ne 0 -or
        $State.queue_overflow_count -ne 0 -or $State.l2_invariant_violation_count -ne 0 -or
        $State.reconciliation_failure_count -ne 0 -or
        -not $Report.account_cash_equation_ok -or $Report.reconciliation -ne "PASS" -or
        -not $State.no_synthetic_facts -or -not $State.no_real_execution) {
      throw "$Phase coverage/readiness invariant failed"
    }
    return
  }
  if ($Phase -eq "qualified") {
    if ($State.qualified_ready_elapsed_ms -lt 3600000 -or -not $State.qualified_ready_complete -or
        $null -eq $State.first_all_ready_ms -or $State.first_all_ready_ms -gt 300000 -or
        $State.minimum_feed_coverage_bps -lt 9500 -or $State.minimum_scope_coverage_bps -lt 9500 -or
        $State.minimum_fx_coverage_bps -lt 9900 -or $State.reference_heartbeat_coverage_bps -lt 9500 -or
        $State.opportunity_heartbeat_coverage_bps -lt 9500 -or
        $State.maximum_feed_outage_ms -gt 60000 -or $State.maximum_fx_outage_ms -gt 60000 -or
        $State.time_regressions -ne 0 -or -not $State.ledger_healthy -or -not $State.funding_calendar_healthy -or
        $State.funding_unavailable_count -ne 0 -or $State.queue_overflow_count -ne 0 -or
        $State.l2_invariant_violation_count -ne 0 -or $State.reconciliation_failure_count -ne 0 -or
        -not $Report.account_cash_equation_ok -or -not $State.no_synthetic_facts -or
        -not $State.no_real_execution -or $Report.reconciliation -ne "PASS") {
      throw "$Phase coverage/readiness invariant failed"
    }
    return
  }
  throw "unknown acceptance phase: $Phase"
}

function Assert-ScanSourcesExist {
  param([Parameter(Mandatory=$true)][string[]]$Paths)
  $missing = @($Paths | Where-Object { -not (Test-Path -LiteralPath $_) })
  if ($missing.Count -ne 0) {
    throw "paper MVP synthetic scan source missing: $($missing -join ', ')"
  }
}
if ($TestOnly) { return }

$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot
$dirty = @(& git status --porcelain)
if ($LASTEXITCODE -ne 0) { throw "git status failed" }
if ($dirty.Count -ne 0) {
  throw "acceptance requires a completely clean worktree, including no untracked source files"
}
$GitSha = (& git rev-parse HEAD).Trim()
if ($LASTEXITCODE -ne 0) { throw "git rev-parse HEAD failed" }
$GitTree = (& git rev-parse 'HEAD^{tree}').Trim()
if ($LASTEXITCODE -ne 0) { throw "git rev-parse HEAD^{tree} failed" }

$Stamp = [DateTimeOffset]::UtcNow.ToString("yyyyMMddTHHmmssZ")
$EvidenceDir = Join-Path $OutputRoot $Stamp
New-Item -ItemType Directory -Force -Path $EvidenceDir | Out-Null

Invoke-NativeGate "UTF-8 validation" "powershell" @(
  "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "scripts/validate_utf8.ps1"
)
Invoke-NativeGate "paper MVP acceptance script tests" "powershell" @(
  "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "scripts/test_acceptance_paper_mvp.ps1"
)
Invoke-NativeGate "cargo fmt --check" "cargo" @("fmt", "--all", "--", "--check")
Invoke-NativeGate "cargo clippy workspace" "cargo" @(
  "clippy", "--workspace", "--all-targets", "--", "-D", "warnings"
)
Invoke-NativeGate "cargo test workspace" "cargo" @("test", "--workspace")
Invoke-NativeGate "cargo release build" "cargo" @("build", "--workspace", "--release")
Invoke-NativeGate "no-live scan" "powershell" @(
  "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "scripts/no_live_scan.ps1"
)
$MonitorBinary = Join-Path $RepoRoot "target/release/perps-monitor.exe"
Invoke-NativeGate "paper MVP release dry-run" $MonitorBinary @(
  "--dry-run", "--config", "config"
)

$paperSources = @(
  "crates/paper-mvp/src",
  "crates/adapter-hyperliquid/src",
  "crates/adapter-lighter/src",
  "crates/adapter-grvt/src",
  "apps/app-monitor/src/live_fx.rs",
  "apps/app-monitor/src/public_path",
  "apps/app-monitor/src/paper_mvp",
  "apps/app-monitor/src/paper_engine.rs",
  "apps/app-monitor/src/paper_public.rs",
  "config/paper_mvp.toml"
)
Assert-ScanSourcesExist -Paths $paperSources
$syntheticHitsPath = Join-Path $EvidenceDir "synthetic_scan_hits.txt"
$syntheticScanArguments = @(
  "-n", "synthetic_root_input|fixtures[/\\]synthetic|--fixture"
) + $paperSources
try {
  Invoke-NativeGate "synthetic path scan" "rg" $syntheticScanArguments -SuccessExitCodes @(1)
} catch {
  $syntheticGate = @($script:NativeGateManifest.gates)[-1]
  if ($syntheticGate.exit_code -eq 0) {
    Copy-Item -LiteralPath (Join-Path $EvidenceDir $syntheticGate.log_path) -Destination $syntheticHitsPath
    throw "paper MVP path references synthetic/fixture inputs; see synthetic_scan_hits.txt"
  }
  throw
}

Assert-CleanWorktree
Write-Provenance
$offline = [ordered]@{
  status = "PASS"
  offline_only = [bool]$OfflineOnly
  utf8 = "PASS"
  fmt = "PASS"
  clippy = "PASS"
  tests = "PASS"
  release_build = "PASS"
  no_live_scan = "PASS"
  dry_run = "PASS"
  synthetic_path_scan = "PASS"
  real_execution_capability_scan = "PASS"
  evidence_dir = $EvidenceDir
  native_gates_path = "native-gates.json"
  native_gates_count = @($script:NativeGateManifest.gates).Count
}
$offline | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 (Join-Path $EvidenceDir "offline-gates.json")

if ($OfflineOnly) {
  Write-Host "paper MVP offline acceptance PASS: $EvidenceDir"
  exit 0
}

if ($SmokeMinutes -lt 10 -or $QualifiedMinutes -lt 60) {
  throw "public smoke must be at least 10 minutes and the qualified gate at least 60 minutes"
}

$SmokeDir = Join-Path $EvidenceDir "smoke"
New-Item -ItemType Directory -Force -Path $SmokeDir | Out-Null
Invoke-NativeGate "real public-data smoke" $MonitorBinary @(
  "--config", "config",
  "--data", $SmokeDir, "--duration", "${SmokeMinutes}m", "--planned-stop"
)

$SmokeState = Join-Path $SmokeDir "acceptance_state.json"
if (-not (Test-Path $SmokeState)) {
  $failure = [ordered]@{
    status = "FAIL"
    stage = "public_smoke"
    reason = "MissingActualPublicDataAcceptanceState"
    expected = "18 feeds, 18 scopes, 2 FX, reference/opportunity heartbeats, ledger health"
    fixture_substitution = $false
    smoke_minutes = $SmokeMinutes
    smoke_dir = $SmokeDir
  }
  $failure | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 (Join-Path $EvidenceDir "public-smoke-failure.json")
  throw "public smoke produced no real-data acceptance_state.json; fixture fallback is forbidden"
}

$smoke = Get-Content -Raw -Encoding UTF8 $SmokeState | ConvertFrom-Json
$SmokeReportPath = Join-Path $SmokeDir "paper-run.json"
if (-not (Test-Path $SmokeReportPath)) {
  throw "public smoke produced no reconciled paper-run.json"
}
$smokeReport = Get-Content -Raw -Encoding UTF8 $SmokeReportPath | ConvertFrom-Json
try {
  Test-PaperAcceptanceState -State $smoke -Report $smokeReport -Phase "public_smoke"
} catch {
  Copy-Item $SmokeState (Join-Path $EvidenceDir "public-smoke-failure-state.json")
  throw
}
$QualifiedDir = Join-Path $EvidenceDir "qualified"
New-Item -ItemType Directory -Force -Path $QualifiedDir | Out-Null
Invoke-NativeGate "qualified ready accumulation" $MonitorBinary @(
  "--config", "config",
  "--data", $QualifiedDir, "--duration", "${QualifiedMinutes}m", "--planned-stop"
)
$QualifiedState = Join-Path $QualifiedDir "acceptance_state.json"
if (-not (Test-Path $QualifiedState)) {
  throw "qualified run produced no acceptance_state.json"
}
$qualified = Get-Content -Raw -Encoding UTF8 $QualifiedState | ConvertFrom-Json
$QualifiedReportPath = Join-Path $QualifiedDir "paper-run.json"
if (-not (Test-Path $QualifiedReportPath)) {
  throw "qualified run produced no reconciled paper-run.json"
}
$qualifiedReport = Get-Content -Raw -Encoding UTF8 $QualifiedReportPath | ConvertFrom-Json
try {
  Test-PaperAcceptanceState -State $qualified -Report $qualifiedReport -Phase "qualified"
} catch {
  Copy-Item $QualifiedState (Join-Path $EvidenceDir "qualified-failure-state.json")
  throw
}
Assert-CleanWorktree
Write-Provenance $QualifiedDir
$success = [ordered]@{
  status = "PASS"
  qualified_ready_elapsed_ms = $qualified.qualified_ready_elapsed_ms
  smoke_minutes = $SmokeMinutes
  evidence_dir = $EvidenceDir
  fixture_substitution = $false
}
$success | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 (Join-Path $EvidenceDir "acceptance.json")
Write-Host "paper MVP acceptance PASS: $EvidenceDir"
