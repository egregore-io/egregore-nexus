#!/usr/bin/env bash
set -uo pipefail

REPORT_DIR="${ADVISORY_REPORT_DIR:-advisory-reports}"
mkdir -p "$REPORT_DIR"
SUMMARY_FILE="$REPORT_DIR/summary.tsv"
printf "lockfile\ttool\texit_code\treport\tbytes\n" > "$SUMMARY_FILE"

mapfile -d '' LOCKFILES < <(
  git ls-files -z | grep -zE '(^|/)(Cargo\.lock|package-lock\.json|pnpm-lock\.yaml|yarn\.lock|bun\.lockb?)$' | sort -z
)

if [ "${#LOCKFILES[@]}" -eq 0 ]; then
  echo "::error::no lockfiles discovered in repository"
  exit 1
fi

failed=0
declare -A REPORT_FOR=()

slugify() {
  local raw="$1"
  raw="${raw//\//__}"
  raw="${raw//./_}"
  printf '%s' "$raw"
}

check_report_non_empty() {
  local lock="$1"
  local tool="$2"
  local rc="$3"
  local report="$4"
  local bytes=0
  if [ -f "$report" ]; then
    bytes=$(wc -c < "$report" | tr -d ' ')
  fi
  if [ "$bytes" -eq 0 ]; then
    echo "::error::missing or empty advisory report for $lock ($tool, report=$report)"
    failed=1
  fi
  printf "%s\t%s\t%s\t%s\t%s\n" "$lock" "$tool" "$rc" "$report" "$bytes" >> "$SUMMARY_FILE"
  echo "summary: lockfile=$lock tool=$tool exit=$rc bytes=$bytes report=$report"
}

check_report_collision() {
  local lock="$1"
  local report="$2"
  if [ -n "${REPORT_FOR[$report]:-}" ]; then
    echo "::error::report path collision for $lock and ${REPORT_FOR[$report]} ($report)"
    failed=1
    return 1
  fi
  REPORT_FOR["$report"]="$lock"
  return 0
}

for lock in "${LOCKFILES[@]}"; do
  dir="$(dirname "$lock")"
  base="$(basename "$lock")"
  slug="$(slugify "$lock")"
  tool=""
  report=""
  err_file=""
  rc=1

  case "$base" in
    Cargo.lock)
      manifest="Cargo.toml"
      if [ "$dir" != "." ]; then
        manifest="$dir/Cargo.toml"
      fi
      use_deny=0
      if [ -f "$manifest" ]; then
        if ws_root="$(cargo metadata --manifest-path "$manifest" --locked --format-version 1 2>/dev/null | python3 -c 'import json, os, sys; print(os.path.realpath(json.load(sys.stdin)["workspace_root"]))' 2>/dev/null)" && [ -n "$ws_root" ]; then
          canon_lock="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$lock")"
          canon_ws_lock="$(python3 -c 'import os, sys; print(os.path.realpath(os.path.join(sys.argv[1], "Cargo.lock")))' "$ws_root")"
          if [ "$canon_ws_lock" = "$canon_lock" ]; then
            use_deny=1
          fi
        fi
      fi
      if [ "$use_deny" -eq 1 ]; then
        tool="cargo-deny"
        report="$REPORT_DIR/cargo-deny-${slug}.txt"
        if ! check_report_collision "$lock" "$report"; then
          printf "%s\t%s\t%s\t%s\t%s\n" "$lock" "$tool" "1" "$report" "0" >> "$SUMMARY_FILE"
          continue
        fi
        echo "::group::cargo-deny $manifest"
        cargo deny --manifest-path "$manifest" --locked --config deny.toml check advisories > "$report" 2>&1
        rc=$?
        echo "::endgroup::"
      else
        tool="cargo-audit"
        report="$REPORT_DIR/cargo-audit-${slug}.json"
        err_file="$REPORT_DIR/cargo-audit-${slug}.err"
        if ! check_report_collision "$lock" "$report"; then
          printf "%s\t%s\t%s\t%s\t%s\n" "$lock" "$tool" "1" "$report" "0" >> "$SUMMARY_FILE"
          continue
        fi
        echo "::warning::falling back to lockfile-only cargo-audit for $lock"
        echo "::group::cargo-audit $lock"
        cargo audit --file "$lock" --json > "$report" 2> "$err_file"
        rc=$?
        echo "::endgroup::"
      fi
      ;;
    pnpm-lock.yaml)
      tool="pnpm-audit"
      report="$REPORT_DIR/pnpm-${slug}.json"
      err_file="$REPORT_DIR/pnpm-${slug}.err"
      if ! check_report_collision "$lock" "$report"; then
        printf "%s\t%s\t%s\t%s\t%s\n" "$lock" "$tool" "1" "$report" "0" >> "$SUMMARY_FILE"
        continue
      fi
      echo "::group::pnpm audit $dir"
      pnpm --dir "$dir" audit --audit-level=moderate --json > "$report" 2> "$err_file"
      rc=$?
      # Only drizzle-kit uses this esbuild for transforms. It never runs the affected development server.
      if [[ "$lock" == gateway/pnpm-lock.yaml && "$rc" == 1 ]] && jq -e '
        .error == null and (.advisories | length == 1) and
        all(.advisories[]; .github_advisory_id == "GHSA-67mh-4wv8-2f99" and
          .module_name == "esbuild" and .severity == "moderate" and
          .findings == [{"version":"0.18.20","paths":[".>drizzle-kit>@esbuild-kit/esm-loader>@esbuild-kit/core-utils>esbuild"]}])
      ' "$report" >/dev/null; then
        echo "::notice::Only the known drizzle-kit esbuild development server advisory remains"
        rc=0
      fi
      echo "::endgroup::"
      ;;
    package-lock.json)
      tool="npm-audit"
      report="$REPORT_DIR/npm-${slug}.json"
      err_file="$REPORT_DIR/npm-${slug}.err"
      if ! check_report_collision "$lock" "$report"; then
        printf "%s\t%s\t%s\t%s\t%s\n" "$lock" "$tool" "1" "$report" "0" >> "$SUMMARY_FILE"
        continue
      fi
      echo "::group::npm audit $dir"
      npm --prefix "$dir" audit --package-lock-only --audit-level=moderate --json > "$report" 2> "$err_file"
      rc=$?
      echo "::endgroup::"
      ;;
    *)
      echo "::error::unsupported lockfile type discovered: $lock"
      printf "%s\t%s\t%s\t%s\t%s\n" "$lock" "unsupported" "1" "" "0" >> "$SUMMARY_FILE"
      failed=1
      continue
      ;;
  esac

  if [ "$rc" -ne 0 ]; then
    echo "::error::$tool reported advisories or failed for $lock (exit $rc)"
    failed=1
  fi
  check_report_non_empty "$lock" "$tool" "$rc" "$report"
done

echo "::group::Advisory coverage summary"
cat "$SUMMARY_FILE"
echo "::endgroup::"

# Final coverage check: every discovered lockfile must have a non-empty report.
if [ "${#REPORT_FOR[@]}" -ne "${#LOCKFILES[@]}" ]; then
  echo "::error::coverage mismatch: discovered ${#LOCKFILES[@]} lockfiles, recorded ${#REPORT_FOR[@]} reports"
  failed=1
fi
for report in "${!REPORT_FOR[@]}"; do
  if [ ! -s "$report" ]; then
    echo "::error::missing or empty report after scan: $report (${REPORT_FOR[$report]})"
    failed=1
  fi
done

exit "$failed"
