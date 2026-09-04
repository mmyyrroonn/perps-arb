#!/usr/bin/env bash
# scripts/no_live_scan.sh — no-live / no-auth / no-order scan (Linux/CI).
# Pattern list is shared with no_live_scan.ps1: scripts/no_live_patterns.txt.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd "$script_dir/.." && pwd -P)"
pattern_file="$script_dir/no_live_patterns.txt"
if [[ ! -r "$pattern_file" ]]; then
  echo "ERROR: unable to read no-live pattern file '$pattern_file'" >&2
  exit 1
fi

patterns=()
while IFS= read -r line || [[ -n "$line" ]]; do
  line="${line%$'\r'}"
  trimmed="${line#"${line%%[![:space:]]*}"}"
  trimmed="${trimmed%"${trimmed##*[![:space:]]}"}"
  [[ -z "$trimmed" || "$trimmed" == \#* ]] && continue
  patterns+=("$trimmed")
done < "$pattern_file"

if [[ ${#patterns[@]} -eq 0 ]]; then
  echo "ERROR: no patterns loaded from '$pattern_file'" >&2
  exit 1
fi

roots=("$repo_root/crates" "$repo_root/apps" "$repo_root/config")
for root in "${roots[@]}"; do
  if [[ ! -d "$root" ]]; then
    echo "ERROR: configured no-live scan root is missing or not a directory: '$root'" >&2
    exit 1
  fi
done

candidate_list=""
cleanup() {
  [[ -n "$candidate_list" ]] && rm -f -- "$candidate_list"
}
trap cleanup EXIT
candidate_list="$(mktemp "${TMPDIR:-/tmp}/perps-arb-no-live-files.XXXXXX")"
fail=0
scanned_files=0

for root in "${roots[@]}"; do
  if ! find "$root" -type f -print0 > "$candidate_list"; then
    echo "ERROR: unable to enumerate no-live scan root '$root'" >&2
    exit 1
  fi
  while IFS= read -r -d '' file; do
    case "$file" in
      *.png|*.jpg|*.jpeg|*.gif|*.webp|*.ico|*.pdf|*.db|*.sqlite) continue ;;
    esac
    file_scanned=1
    for p in "${patterns[@]}"; do
      if LC_ALL=C grep -Eq -- "$p" "$file" 2>/dev/null; then
        echo "FORBIDDEN pattern '$p' in $file"
        fail=1
      else
        grep_status=$?
        if [[ "$grep_status" -ne 1 ]]; then
          echo "ERROR: unable to scan candidate '$file' with pattern '$p' (grep exit $grep_status)" >&2
          file_scanned=0
          break
        fi
      fi
    done
    if [[ "$file_scanned" -eq 0 ]]; then
      exit 1
    fi
    scanned_files=$((scanned_files + 1))
  done < "$candidate_list"
  : > "$candidate_list"
done

if [[ "$scanned_files" -eq 0 ]]; then
  echo "ERROR: no non-skipped files were scanned under '$repo_root'" >&2
  exit 1
fi
if [[ "$fail" -ne 0 ]]; then
  exit 1
fi
echo "no-live scan OK (shared patterns; scanned $scanned_files files)"
exit 0
