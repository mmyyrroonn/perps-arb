# scripts/no_live_scan.ps1
# No-live / no-auth / no-order scan over crates, apps, config.
# Pattern list is shared with no_live_scan.sh: scripts/no_live_patterns.txt.
$ErrorActionPreference = 'Stop'

$patternFile = Join-Path $PSScriptRoot 'no_live_patterns.txt'
# The shared file uses POSIX classes for grep -E; translate for .NET regex.
try {
  $patternLines = Get-Content -LiteralPath $patternFile -ErrorAction Stop
} catch {
  Write-Host "ERROR: unable to read no-live pattern file '$patternFile': $($_.Exception.Message)"
  exit 1
}
$patterns = @($patternLines | Where-Object {
    $_.Trim() -ne '' -and -not $_.Trim().StartsWith('#')
  } | ForEach-Object { $_.Trim() -replace '\[\[:space:\]\]', '\s' })
if ($patterns.Count -eq 0) {
  Write-Host "ERROR: no patterns loaded from '$patternFile'"
  exit 1
}

$repoRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$rootNames = @('crates', 'apps', 'config')
$roots = @($rootNames | ForEach-Object { Join-Path $repoRoot $_ })
foreach ($root in $roots) {
  if (-not (Test-Path -LiteralPath $root -PathType Container)) {
    Write-Host "ERROR: configured no-live scan root is missing or not a directory: '$root'"
    exit 1
  }
}

# Skip obvious non-source noise under roots if any.
$skipName = @('*.png', '*.jpg', '*.jpeg', '*.gif', '*.webp', '*.ico', '*.pdf', '*.db', '*.sqlite')
$fail = $false
$scannedFiles = 0
foreach ($root in $roots) {
  try {
    $files = @(Get-ChildItem -LiteralPath $root -Recurse -File -Force -ErrorAction Stop)
  } catch {
    Write-Host "ERROR: unable to enumerate no-live scan root '$root': $($_.Exception.Message)"
    exit 1
  }
  foreach ($file in $files) {
    $skip = $false
    foreach ($g in $skipName) {
      if ($file.Name -clike $g) { $skip = $true; break }
    }
    if ($skip) { continue }
    try {
      $lines = @(Get-Content -LiteralPath $file.FullName -ErrorAction Stop)
    } catch {
      Write-Host "ERROR: unable to read no-live scan candidate '$($file.FullName)': $($_.Exception.Message)"
      exit 1
    }
    $scannedFiles++
    foreach ($line in $lines) {
      foreach ($pattern in $patterns) {
        if ($line -cmatch $pattern) {
          Write-Host "FORBIDDEN pattern '$pattern' in $($file.FullName)"
          $fail = $true
        }
      }
    }
  }
}
if ($scannedFiles -eq 0) {
  Write-Host "ERROR: no non-skipped files were scanned under '$repoRoot'"
  exit 1
}
if ($fail) { exit 1 }
Write-Host "no-live scan OK (shared patterns; scanned $scannedFiles files)"
exit 0
