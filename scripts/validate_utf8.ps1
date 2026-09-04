$ErrorActionPreference = 'Stop'

$utf8 = [System.Text.UTF8Encoding]::new($false, $true)
$invalidPaths = foreach ($path in (& git ls-files -- '*.rs')) {
    try {
        $null = $utf8.GetString([System.IO.File]::ReadAllBytes($path))
    }
    catch [System.Text.DecoderFallbackException] {
        $path
    }
}

if ($invalidPaths.Count -gt 0) {
    foreach ($path in $invalidPaths) {
        [System.Console]::Error.WriteLine("Invalid UTF-8: $path")
    }
    exit 1
}

# Valid-UTF-8 mojibake guard: GBK-mangled punctuation that once slipped into
# comments (e.g. em dash -> U+9225). Characters are built from code points so
# this script parses identically under any PowerShell source encoding.
$mojibakeClass = -join @([char]0x9225, [char]0x922B, [char]0x922E, [char]0x951B, [char]0x9286, [char]0x5B00)
$mojibakeSequence = -join @([char]0x951F, [char]0x65A4, [char]0x62F7)
$mojibake = [regex]("[$mojibakeClass]|$mojibakeSequence")
$mojibakePaths = foreach ($path in (& git ls-files -- '*.rs')) {
    $text = $utf8.GetString([System.IO.File]::ReadAllBytes($path))
    if ($mojibake.IsMatch($text)) {
        $path
    }
}

if ($mojibakePaths.Count -gt 0) {
    foreach ($path in $mojibakePaths) {
        [System.Console]::Error.WriteLine("Mojibake artifact in: $path")
    }
    exit 1
}
