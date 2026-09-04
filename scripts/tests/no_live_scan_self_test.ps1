# Fail-closed contract tests for scripts/no_live_scan.ps1.
$ErrorActionPreference = 'Stop'

$sourceScanner = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\no_live_scan.ps1'))
$sourcePatterns = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\no_live_patterns.txt'))
$testRoot = Join-Path ([IO.Path]::GetTempPath()) ("perps-arb-no-live-ps-{0}" -f [guid]::NewGuid().ToString('N'))
$miniRepo = Join-Path $testRoot 'repo'
$outsideCwd = Join-Path $testRoot 'outside'
$scanner = Join-Path $miniRepo 'scripts\no_live_scan.ps1'
$patterns = Join-Path $miniRepo 'scripts\no_live_patterns.txt'
$failures = [Collections.Generic.List[string]]::new()

function Reset-Roots {
  foreach ($name in @('crates', 'apps', 'config')) {
    $path = Join-Path $miniRepo $name
    if (Test-Path -LiteralPath $path) {
      Remove-Item -LiteralPath $path -Recurse -Force
    }
    New-Item -ItemType Directory -Path $path | Out-Null
  }
}

function Set-Candidate([string]$content) {
  [IO.File]::WriteAllText((Join-Path $miniRepo 'apps\candidate.rs'), $content)
}

function Invoke-Scanner([string]$workingDirectory) {
  $shell = (Get-Process -Id $PID).Path
  Push-Location $workingDirectory
  try {
    $lines = & $shell -NoProfile -ExecutionPolicy Bypass -File $scanner 2>&1
    $script:scanExit = $LASTEXITCODE
    $script:scanOutput = ($lines | Out-String)
  } finally {
    Pop-Location
  }
}

function Expect-Exit([string]$label, [bool]$success) {
  $actualSuccess = $script:scanExit -eq 0
  if ($actualSuccess -ne $success) {
    $failures.Add("$label expected success=$success, exit=$($script:scanExit): $($script:scanOutput.Trim())")
  }
}

function Expect-OneScanned([string]$label) {
  if ($script:scanOutput -notmatch 'scanned 1 files') {
    $failures.Add("$label did not prove one scanned file: $($script:scanOutput.Trim())")
  }
}

try {
  New-Item -ItemType Directory -Path (Join-Path $miniRepo 'scripts'), $outsideCwd -Force | Out-Null
  Copy-Item -LiteralPath $sourceScanner -Destination $scanner
  Copy-Item -LiteralPath $sourcePatterns -Destination $patterns

  Reset-Roots
  Invoke-Scanner $miniRepo
  Expect-Exit 'zero candidate files fail closed' $false

  Reset-Roots
  Set-Candidate 'pub const MODE: &str = "public-only";'
  Invoke-Scanner $outsideCwd
  Expect-Exit 'benign outside-cwd scan' $true
  Expect-OneScanned 'benign outside-cwd scan'

  Remove-Item -LiteralPath (Join-Path $miniRepo 'config') -Recurse -Force
  Invoke-Scanner $outsideCwd
  Expect-Exit 'missing configured root fails closed' $false

  Reset-Roots
  Set-Candidate 'let private_key = "poison";'
  Invoke-Scanner $outsideCwd
  Expect-Exit 'canonical poison outside cwd' $false

  Reset-Roots
  Set-Candidate 'let Private_Key = "case-sensitive near miss";'
  Invoke-Scanner $miniRepo
  Expect-Exit 'mixed-case near miss' $true
  Expect-OneScanned 'mixed-case near miss'

  Reset-Roots
  [IO.File]::WriteAllText((Join-Path $miniRepo 'apps\candidate.PNG'), 'benign uppercase extension')
  Invoke-Scanner $miniRepo
  Expect-Exit 'uppercase extension parity' $true
  Expect-OneScanned 'uppercase extension parity'

  $patternLines = [IO.File]::ReadAllLines($sourcePatterns)
  [IO.File]::WriteAllText($patterns, (($patternLines -join "`r`n") + "`r`n"), [Text.UTF8Encoding]::new($false))
  Reset-Roots
  Set-Candidate 'let private_key = "crlf-pattern-poison";'
  Invoke-Scanner $miniRepo
  Expect-Exit 'CRLF pattern canonical poison' $false

  Copy-Item -LiteralPath $sourcePatterns -Destination $patterns -Force
  Reset-Roots
  $lockedPath = Join-Path $miniRepo 'apps\locked.rs'
  Set-Candidate 'pub const LOCKED: bool = true;'
  Move-Item -LiteralPath (Join-Path $miniRepo 'apps\candidate.rs') -Destination $lockedPath
  $lock = [IO.File]::Open($lockedPath, [IO.FileMode]::Open, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
  try {
    Invoke-Scanner $miniRepo
  } finally {
    $lock.Dispose()
  }
  Expect-Exit 'candidate read error fails closed' $false
} finally {
  $tempRoot = [IO.Path]::GetFullPath([IO.Path]::GetTempPath())
  $resolvedTestRoot = [IO.Path]::GetFullPath($testRoot)
  if (-not $resolvedTestRoot.StartsWith($tempRoot, [StringComparison]::OrdinalIgnoreCase) -or
      -not (Split-Path -Leaf $resolvedTestRoot).StartsWith('perps-arb-no-live-ps-', [StringComparison]::Ordinal)) {
    throw "refusing to clean unexpected self-test path: $resolvedTestRoot"
  }
  if (Test-Path -LiteralPath $resolvedTestRoot) {
    Remove-Item -LiteralPath $resolvedTestRoot -Recurse -Force
  }
}

if ($failures.Count -ne 0) {
  foreach ($failure in $failures) {
    Write-Host "SELF-TEST FAIL: $failure"
  }
  exit 1
}
Write-Host 'no-live PowerShell self-test PASS'
exit 0
