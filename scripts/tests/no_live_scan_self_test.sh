#!/usr/bin/env bash
# Fail-closed contract tests for scripts/no_live_scan.sh.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
source_scanner="$script_dir/../no_live_scan.sh"
source_patterns="$script_dir/../no_live_patterns.txt"
temp_base="$(cd "${TMPDIR:-/tmp}" && pwd -P)"
test_root="$(mktemp -d "$temp_base/perps-arb-no-live-sh.XXXXXX")"
mini_repo="$test_root/repo"
outside_cwd="$test_root/outside"
scanner="$mini_repo/scripts/no_live_scan.sh"
patterns="$mini_repo/scripts/no_live_patterns.txt"
failures=0

cleanup() {
  case "$test_root" in
    "$temp_base"/perps-arb-no-live-sh.*) rm -rf -- "$test_root" ;;
    *) echo "refusing to clean unexpected self-test path: $test_root" >&2; exit 1 ;;
  esac
}
trap cleanup EXIT

reset_roots() {
  rm -rf -- "$mini_repo/crates" "$mini_repo/apps" "$mini_repo/config"
  mkdir -p "$mini_repo/crates" "$mini_repo/apps" "$mini_repo/config"
}

set_candidate() {
  printf '%s\n' "$1" > "$mini_repo/apps/candidate.rs"
}

run_scanner() {
  local working_directory="$1"
  set +e
  scan_output="$(cd "$working_directory" && bash "$scanner" 2>&1)"
  scan_exit=$?
  set -e
}

expect_exit() {
  local label="$1"
  local expected="$2"
  if [[ "$scan_exit" -ne "$expected" ]]; then
    echo "SELF-TEST FAIL: $label expected exit=$expected, got $scan_exit: $scan_output" >&2
    failures=$((failures + 1))
  fi
}

expect_one_scanned() {
  local label="$1"
  if [[ "$scan_output" != *"scanned 1 files"* ]]; then
    echo "SELF-TEST FAIL: $label did not prove one scanned file: $scan_output" >&2
    failures=$((failures + 1))
  fi
}

mkdir -p "$mini_repo/scripts" "$outside_cwd"
cp "$source_scanner" "$scanner"
cp "$source_patterns" "$patterns"

reset_roots
run_scanner "$mini_repo"
expect_exit 'zero candidate files fail closed' 1

reset_roots
set_candidate 'pub const MODE: &str = "public-only";'
run_scanner "$outside_cwd"
expect_exit 'benign outside-cwd scan' 0
expect_one_scanned 'benign outside-cwd scan'

rm -rf -- "$mini_repo/config"
run_scanner "$outside_cwd"
expect_exit 'missing configured root fails closed' 1

reset_roots
set_candidate 'let private_key = "poison";'
run_scanner "$outside_cwd"
expect_exit 'canonical poison outside cwd' 1

reset_roots
set_candidate 'let Private_Key = "case-sensitive near miss";'
run_scanner "$mini_repo"
expect_exit 'mixed-case near miss' 0
expect_one_scanned 'mixed-case near miss'

reset_roots
printf '%s\n' 'benign uppercase extension' > "$mini_repo/apps/candidate.PNG"
run_scanner "$mini_repo"
expect_exit 'uppercase extension parity' 0
expect_one_scanned 'uppercase extension parity'

awk '{ sub(/\r$/, ""); printf "%s\r\n", $0 }' "$source_patterns" > "$patterns"
reset_roots
set_candidate 'let private_key = "crlf-pattern-poison";'
run_scanner "$mini_repo"
expect_exit 'CRLF pattern canonical poison' 1

# chmod 000 is not a reliable unreadability primitive for root or Git Bash on
# Windows. A PATH-local grep that returns its documented read/error status
# deterministically proves that scanner errors above 1 fail closed.
cp "$source_patterns" "$patterns"
reset_roots
set_candidate 'pub const READABLE: bool = true;'
fake_bin="$test_root/fake-bin"
mkdir -p "$fake_bin"
printf '%s\n' '#!/usr/bin/env bash' 'exit 2' > "$fake_bin/grep"
chmod +x "$fake_bin/grep"
set +e
scan_output="$(cd "$mini_repo" && PATH="$fake_bin:$PATH" bash "$scanner" 2>&1)"
scan_exit=$?
set -e
expect_exit 'grep read error fails closed' 1

if [[ "$failures" -ne 0 ]]; then
  echo "no-live Bash self-test FAILED ($failures assertions)" >&2
  exit 1
fi
echo 'no-live Bash self-test PASS'
exit 0
