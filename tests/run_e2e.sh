#!/usr/bin/env bash
set -euo pipefail

export CI=true

if [ -n "${BASH_SOURCE[0]:-}" ]; then
  SCRIPT_PATH="${BASH_SOURCE[0]}"
else
  SCRIPT_PATH="$0"
fi
SCRIPT_DIR="$(cd "$(dirname "$SCRIPT_PATH")" && pwd)"
DEFAULT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
FIXTURES_DIR="$SCRIPT_DIR/fixtures"
PY_VALIDATOR="$SCRIPT_DIR/check_completeness_and_citations.py"
JS_VALIDATOR="$SCRIPT_DIR/validate_diagrams.mjs"
RUBRIC_FILE="$SCRIPT_DIR/rubric.md"
DIAGRAM_TIMEOUT_MS="${E2E_DIAGRAM_TIMEOUT_MS:-120000}"

MODE="deliverable"
TIER="all"
TARGET_ROOT="$DEFAULT_ROOT"
INSTALL_DEPS=0
JSON_FLAG=""
TMP_STAGE_ROOT=""

cleanup() {
  if [ -n "$TMP_STAGE_ROOT" ] && [ -d "$TMP_STAGE_ROOT" ]; then
    rm -rf "$TMP_STAGE_ROOT"
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF'
Usage: tests/run_e2e.sh [OPTIONS]

Canonical Tier 1-4 E2E Verification Runner for Dev AI System Technical Plan.

Options:
  --self-test           Run Tiers 1-4 against positive and negative fixtures in tests/fixtures/
  --tier <1|2|3|4|all>  Run a specific verification tier or all tiers (default: all)
  --root <path>         Deliverable root path (default: parent of tests/ directory)
  --install-deps        Attempt offline-preferred npm install if tests/node_modules is missing
  --json                Emit JSON output from underlying validators
  -h, --help            Show this help message and exit
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --self-test)
      MODE="self-test"
      shift
      ;;
    --tier)
      if [ "$#" -lt 2 ]; then
        echo "ERROR: --tier requires an argument (1|2|3|4|all)" >&2
        exit 2
      fi
      TIER="$2"
      shift 2
      ;;
    --root)
      if [ "$#" -lt 2 ]; then
        echo "ERROR: --root requires a directory path" >&2
        exit 2
      fi
      TARGET_ROOT="$2"
      shift 2
      ;;
    --install-deps)
      INSTALL_DEPS=1
      shift
      ;;
    --json)
      JSON_FLAG="--json"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

case "$TIER" in
  1|2|3|4|all) ;;
  *)
    echo "ERROR: Invalid --tier '$TIER'. Expected 1, 2, 3, 4, or all." >&2
    exit 2
    ;;
esac

log_info() {
  if [ -n "$JSON_FLAG" ]; then
    printf '[E2E] %s\n' "$1" >&2
  else
    printf '[E2E] %s\n' "$1"
  fi
}

log_fail() {
  printf '[E2E][FAIL] %s\n' "$1" >&2
}

ensure_tmp_root() {
  if [ -z "$TMP_STAGE_ROOT" ]; then
    TMP_STAGE_ROOT="$(mktemp -d)"
  fi
}

preflight_deps() {
  if ! command -v python3 >/dev/null 2>&1; then
    log_fail "python3 not found on PATH (Python >= 3.10 required)."
    exit 2
  fi
  if ! command -v node >/dev/null 2>&1; then
    log_fail "node not found on PATH (Node.js >= 18 required)."
    exit 2
  fi
  if [ ! -f "$PY_VALIDATOR" ]; then
    log_fail "Missing validator script: $PY_VALIDATOR"
    exit 2
  fi
  if [ ! -f "$JS_VALIDATOR" ]; then
    log_fail "Missing Mermaid validator script: $JS_VALIDATOR"
    exit 2
  fi

  if [ "$TIER" = "all" ] || [ "$TIER" = "4" ] || [ "$MODE" = "self-test" ]; then
    if [ ! -d "$SCRIPT_DIR/node_modules/mermaid" ] || [ ! -d "$SCRIPT_DIR/node_modules/jsdom" ]; then
      if [ "$INSTALL_DEPS" = "1" ] || [ "${E2E_AUTO_INSTALL:-0}" = "1" ]; then
        if [ ! -f "$SCRIPT_DIR/package.json" ]; then
          log_fail "Missing $SCRIPT_DIR/package.json; cannot install Node dependencies."
          exit 2
        fi
        log_info "tests/node_modules missing; installing offline-preferred Node dependencies..."
        if [ -f "$SCRIPT_DIR/package-lock.json" ]; then
          npm ci --prefix "$SCRIPT_DIR" --prefer-offline --no-audit --no-fund </dev/null
        else
          npm install --prefix "$SCRIPT_DIR" --prefer-offline --no-audit --no-fund </dev/null
        fi
      else
        log_fail "Missing Node dependencies (mermaid/jsdom) in $SCRIPT_DIR/node_modules."
        printf '       Run: (cd "%s" && npm install --prefer-offline --no-audit --no-fund)\n' "$SCRIPT_DIR" >&2
        printf '       Or pass --install-deps / E2E_AUTO_INSTALL=1.\n' >&2
        exit 2
      fi
    fi
  fi
}

run_py_tier() {
  local root_dir="$1"
  local tier_num="$2"
  local diag_json="${3:-}"
  local cmd_args
  if [ -n "$diag_json" ]; then
    if [ -n "$JSON_FLAG" ]; then
      python3 "$PY_VALIDATOR" --root "$root_dir" --tier "$tier_num" --rubric "$RUBRIC_FILE" --diagrams-json "$diag_json" --json </dev/null
    else
      python3 "$PY_VALIDATOR" --root "$root_dir" --tier "$tier_num" --rubric "$RUBRIC_FILE" --diagrams-json "$diag_json" </dev/null
    fi
  else
    if [ -n "$JSON_FLAG" ]; then
      python3 "$PY_VALIDATOR" --root "$root_dir" --tier "$tier_num" --rubric "$RUBRIC_FILE" --json </dev/null
    else
      python3 "$PY_VALIDATOR" --root "$root_dir" --tier "$tier_num" --rubric "$RUBRIC_FILE" </dev/null
    fi
  fi
}

emit_combined_json() {
  local root_dir="$1"
  local tiers_label="$2"
  local diag_json="$3"
  local py_json="$4"
  local js_rc="$5"
  local py_rc="$6"
  python3 - "$root_dir" "$tiers_label" "$diag_json" "$py_json" "$js_rc" "$py_rc" <<'PYEOF'
import json
import pathlib
import sys

root_dir, tiers_label, diag_path_s, py_path_s, js_rc_s, py_rc_s = sys.argv[1:7]
js_rc = int(js_rc_s)
py_rc = int(py_rc_s)

def load_or_none(path_s):
    p = pathlib.Path(path_s)
    if not p.is_file() or p.stat().st_size == 0:
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return None

diag_obj = load_or_none(diag_path_s)
py_obj = load_or_none(py_path_s)
overall_passed = (
    js_rc == 0
    and py_rc == 0
    and bool(diag_obj and diag_obj.get("passed"))
    and bool(py_obj and py_obj.get("passed"))
)
tiers = [1, 2, 3, 4] if tiers_label == "all" else [int(tiers_label)]
out = {
    "root": str(pathlib.Path(root_dir).resolve()),
    "tiers": tiers,
    "passed": overall_passed,
    "exit_codes": {"diagrams": js_rc, "completeness": py_rc},
    "diagrams": diag_obj,
    "completeness": py_obj,
}
print(json.dumps(out, indent=2))
PYEOF
}

run_deliverable_tier() {
  local root_dir="$1"
  local tier_num="$2"
  case "$tier_num" in
    1)
      log_info "Running Tier 1 (Feature Coverage, Placeholders & Link Integrity) on $root_dir"
      run_py_tier "$root_dir" 1
      ;;
    2)
      log_info "Running Tier 2 (Boundary, Error & Edge-Case Coverage) on $root_dir"
      run_py_tier "$root_dir" 2
      ;;
    3)
      log_info "Running Tier 3 (Cross-Feature IC-1..IC-5 & Citation Traceability) on $root_dir"
      run_py_tier "$root_dir" 3
      ;;
    4)
      log_info "Running Tier 4 (Real Mermaid v12 Sweep + 3-Area Coverage + Rubric) on $root_dir"
      ensure_tmp_root
      local diag_json="$TMP_STAGE_ROOT/diagrams_tier4.json"
      local diag_err="$TMP_STAGE_ROOT/diagrams_tier4.err"
      local py_json="$TMP_STAGE_ROOT/completeness_tier4.json"
      local js_rc=0
      local py_rc=0
      set +e
      node "$JS_VALIDATOR" --root "$root_dir" --require-nonempty --strict-ic5 --timeout-ms "$DIAGRAM_TIMEOUT_MS" --json </dev/null > "$diag_json" 2> "$diag_err"
      js_rc=$?
      set -e

      if [ -s "$diag_err" ]; then
        cat "$diag_err" >&2
      fi

      if [ -n "$JSON_FLAG" ]; then
        set +e
        if [ -s "$diag_json" ]; then
          python3 "$PY_VALIDATOR" --root "$root_dir" --tier 4 --rubric "$RUBRIC_FILE" --diagrams-json "$diag_json" --json </dev/null > "$py_json"
          py_rc=$?
        else
          python3 "$PY_VALIDATOR" --root "$root_dir" --tier 4 --rubric "$RUBRIC_FILE" --json </dev/null > "$py_json"
          py_rc=$?
        fi
        set -e
        emit_combined_json "$root_dir" "4" "$diag_json" "$py_json" "$js_rc" "$py_rc"
        if [ "$js_rc" -ne 0 ]; then
          log_fail "Mermaid v12 validation failed (rc=$js_rc) on $root_dir"
          return "$js_rc"
        fi
        return "$py_rc"
      fi

      if [ ! -s "$diag_json" ]; then
        log_fail "Mermaid v12 validation failed with empty JSON output (rc=$js_rc) on $root_dir"
        if [ "$js_rc" -ne 0 ]; then
          return "$js_rc"
        fi
        return 2
      fi

      python3 - "$diag_json" <<'PYEOF'
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as fh:
        data = json.load(fh)
except Exception as exc:
    print(f"[E2E][FAIL] Failed to parse Mermaid validator JSON: {exc}", file=sys.stderr)
    sys.exit(2)
print(f"Mermaid v12 validation: scanned={data['total_files_scanned']} file(s), blocks={data['total_blocks']}, passed={data['passed_count']}, failed={data['failed_count']}")
for b in data.get("blocks", []):
    tag = "PASS" if b["ok"] else "FAIL"
    info = f"{b['headerType']} -> {b['detectedType']}" if b["ok"] else f"{b['headerType'] or 'unknown'}: {b['error']}"
    line = f"  [{tag}] {b['file']}:{b['startLine']}-{b['endLine']} ({info})"
    print(line, file=sys.stdout if b["ok"] else sys.stderr)
PYEOF
      if [ "$js_rc" -ne 0 ]; then
        log_fail "Mermaid v12 validation failed (rc=$js_rc) on $root_dir"
        return "$js_rc"
      fi
      run_py_tier "$root_dir" 4 "$diag_json"
      ;;
  esac
}

run_all_tiers_json() {
  local root_dir="$1"
  ensure_tmp_root
  local diag_json="$TMP_STAGE_ROOT/diagrams_all.json"
  local diag_err="$TMP_STAGE_ROOT/diagrams_all.err"
  local py_json="$TMP_STAGE_ROOT/completeness_all.json"
  local js_rc=0
  local py_rc=0

  log_info "Running Tiers 1-4 (--json) on $root_dir"
  set +e
  node "$JS_VALIDATOR" --root "$root_dir" --require-nonempty --strict-ic5 --timeout-ms "$DIAGRAM_TIMEOUT_MS" --json </dev/null > "$diag_json" 2> "$diag_err"
  js_rc=$?
  set -e

  if [ -s "$diag_err" ]; then
    cat "$diag_err" >&2
  fi

  set +e
  if [ -s "$diag_json" ]; then
    python3 "$PY_VALIDATOR" --root "$root_dir" --tier all --rubric "$RUBRIC_FILE" --diagrams-json "$diag_json" --json </dev/null > "$py_json"
    py_rc=$?
  else
    python3 "$PY_VALIDATOR" --root "$root_dir" --tier all --rubric "$RUBRIC_FILE" --json </dev/null > "$py_json"
    py_rc=$?
  fi
  set -e

  emit_combined_json "$root_dir" "all" "$diag_json" "$py_json" "$js_rc" "$py_rc"
  if [ "$js_rc" -ne 0 ]; then
    return "$js_rc"
  fi
  return "$py_rc"
}

stage_overlay_fixture() {
  local overlay_dir="$1"
  ensure_tmp_root
  local stage_dir="$TMP_STAGE_ROOT/$(basename "$overlay_dir")"
  rm -rf "$stage_dir"
  mkdir -p "$stage_dir"
  cp -R "$FIXTURES_DIR/valid_plan/." "$stage_dir/"
  if [ -d "$overlay_dir" ]; then
    cp -R "$overlay_dir/." "$stage_dir/"
  fi
  printf '%s' "$stage_dir"
}

assert_negative_py() {
  local name="$1"
  local tier_num="$2"
  local expected_pattern="$3"
  local diag_json="${4:-}"
  local staged_dir
  local output=""
  local rc=0

  staged_dir="$(stage_overlay_fixture "$FIXTURES_DIR/$name")"
  set +e
  if [ -n "$diag_json" ]; then
    output="$(python3 "$PY_VALIDATOR" --root "$staged_dir" --tier "$tier_num" --rubric "$RUBRIC_FILE" --diagrams-json "$diag_json" </dev/null 2>&1)"
  else
    output="$(python3 "$PY_VALIDATOR" --root "$staged_dir" --tier "$tier_num" --rubric "$RUBRIC_FILE" </dev/null 2>&1)"
  fi
  rc=$?
  set -e

  if [ "$rc" -eq 0 ]; then
    log_fail "Negative fixture '$name' unexpectedly PASSED Tier $tier_num (expected non-zero exit)."
    printf '%s\n' "$output" >&2
    return 1
  fi
  if ! printf '%s' "$output" | grep -Eqi "$expected_pattern"; then
    log_fail "Negative fixture '$name' failed (rc=$rc) but output did not match /$expected_pattern/."
    printf '%s\n' "$output" >&2
    return 1
  fi
  log_info "PASS (expected failure caught): $name [Tier $tier_num, rc=$rc]"
}

assert_negative_mermaid_target() {
  local label="$1"
  local target_path="$2"
  local expected_pattern="$3"
  local mode_flag="$4"
  local output=""
  local rc=0

  set +e
  output="$(node "$JS_VALIDATOR" "$mode_flag" "$target_path" --require-nonempty --strict-ic5 --timeout-ms "$DIAGRAM_TIMEOUT_MS" </dev/null 2>&1)"
  rc=$?
  set -e

  if [ "$rc" -ne 1 ]; then
    log_fail "Negative Mermaid fixture '$label' returned rc=$rc (expected rc=1 parse/IC-5 failure; rc=2 indicates timeout/infra error)."
    printf '%s\n' "$output" >&2
    return 1
  fi
  if ! printf '%s' "$output" | grep -Eqi "$expected_pattern"; then
    log_fail "Negative Mermaid fixture '$label' failed (rc=$rc) but output did not match /$expected_pattern/."
    printf '%s\n' "$output" >&2
    return 1
  fi
  log_info "PASS (expected Mermaid parse error caught): $label [rc=$rc]"
}

run_self_tests() {
  ensure_tmp_root
  local valid_dir="$FIXTURES_DIR/valid_plan"
  local failures=0

  if [ ! -d "$valid_dir" ]; then
    log_fail "Missing valid fixture directory: $valid_dir"
    exit 2
  fi

  log_info "=== Self-Test Positive Baseline: valid_plan ==="
  if [ "$TIER" = "all" ] || [ "$TIER" = "1" ]; then
    run_deliverable_tier "$valid_dir" 1 || failures=$((failures + 1))
  fi
  if [ "$TIER" = "all" ] || [ "$TIER" = "2" ]; then
    run_deliverable_tier "$valid_dir" 2 || failures=$((failures + 1))
  fi
  if [ "$TIER" = "all" ] || [ "$TIER" = "3" ]; then
    run_deliverable_tier "$valid_dir" 3 || failures=$((failures + 1))
  fi
  if [ "$TIER" = "all" ] || [ "$TIER" = "4" ]; then
    run_deliverable_tier "$valid_dir" 4 || failures=$((failures + 1))
  fi

  log_info "=== Self-Test Negative Fixtures ==="
  if [ "$TIER" = "all" ] || [ "$TIER" = "1" ]; then
    assert_negative_py "invalid_placeholders" 1 "placeholder|TBD|TODO" || failures=$((failures + 1))
    assert_negative_py "invalid_broken_links" 1 "link|anchor|missing" || failures=$((failures + 1))
  fi

  if [ "$TIER" = "all" ] || [ "$TIER" = "2" ]; then
    # Verify invalid_missing_boundary passes Tier 1, then fails Tier 2
    local boundary_stage
    boundary_stage="$(stage_overlay_fixture "$FIXTURES_DIR/invalid_missing_boundary")"
    if ! python3 "$PY_VALIDATOR" --root "$boundary_stage" --tier 1 --rubric "$RUBRIC_FILE" </dev/null >/dev/null; then
      log_fail "invalid_missing_boundary should pass Tier 1 before failing Tier 2."
      failures=$((failures + 1))
    else
      log_info "PASS (isolation verified): invalid_missing_boundary passes Tier 1"
      assert_negative_py "invalid_missing_boundary" 2 "boundary|docker\.sock|update-refs|POST /channels" || failures=$((failures + 1))
    fi

    # Verify invalid_mermaid_syntax fails real Mermaid v12 parser (corpus + per-file)
    local mermaid_err_rx="Mermaid syntax/parse error|UNCLOSED_MERMAID_FENCE|EMPTY_MERMAID_BLOCK|IC-5|Disallowed diagram type"
    assert_negative_mermaid_target "invalid_mermaid_syntax (corpus)" "$FIXTURES_DIR/invalid_mermaid_syntax" "$mermaid_err_rx" "--root" || failures=$((failures + 1))
    for mfile in "$FIXTURES_DIR/invalid_mermaid_syntax"/*.md; do
      assert_negative_mermaid_target "invalid_mermaid_syntax/$(basename "$mfile")" "$mfile" "$mermaid_err_rx" "--files" || failures=$((failures + 1))
    done
  fi

  if [ "$TIER" = "all" ] || [ "$TIER" = "3" ]; then
    assert_negative_py "invalid_uncited_claims" 3 "citation|Cited Sources|example\.com|unresolved|Dangling" || failures=$((failures + 1))
  fi

  if [ "$TIER" = "all" ] || [ "$TIER" = "4" ]; then
    local missing_area_stage
    missing_area_stage="$(stage_overlay_fixture "$FIXTURES_DIR/invalid_missing_diagram_area")"
    local missing_area_diag="$TMP_STAGE_ROOT/missing_area_diag.json"
    if ! node "$JS_VALIDATOR" --root "$missing_area_stage" --require-nonempty --strict-ic5 --timeout-ms "$DIAGRAM_TIMEOUT_MS" --json </dev/null > "$missing_area_diag"; then
      log_fail "invalid_missing_diagram_area should have valid Mermaid syntax before Tier 4 semantic check."
      failures=$((failures + 1))
    elif ! python3 "$PY_VALIDATOR" --root "$missing_area_stage" --tier 1,2,3 --rubric "$RUBRIC_FILE" </dev/null >/dev/null; then
      log_fail "invalid_missing_diagram_area should pass Tiers 1-3 before failing Tier 4 coverage."
      failures=$((failures + 1))
    else
      log_info "PASS (isolation verified): invalid_missing_diagram_area passes validate_diagrams.mjs and Tiers 1-3"
      assert_negative_py "invalid_missing_diagram_area" 4 "discord|area|diagram|coverage" "$missing_area_diag" || failures=$((failures + 1))
    fi
  fi

  if [ "$TIER" = "all" ]; then
    log_info "=== Self-Test Regression Probes (Iteration 2 Hardening) ==="
    run_regression_probes || failures=$((failures + 1))
  fi

  if [ "$failures" -ne 0 ]; then
    log_fail "Self-test suite failed ($failures failure(s))."
    exit 1
  fi
  log_info "ALL SELF-TESTS PASSED (valid_plan 100% pass; all 6 negative fixture suites + regression probes passed)."
}

run_regression_probes() {
  ensure_tmp_root
  local reg_root="$TMP_STAGE_ROOT/regressions"
  rm -rf "$reg_root"
  mkdir -p "$reg_root/js_corpus" "$reg_root/sym_targets"

  # 1. Batched real Mermaid v12 regression corpus
  cat > "$reg_root/js_corpus/01_init_multiline_graph.md" <<'EOF'
```mermaid
%%{init: {
  "theme": "dark"
}}%%
graph TD
  A["One"] --> B["Two"]
```
EOF

  cat > "$reg_root/js_corpus/02_init_sameline_graph.md" <<'EOF'
```mermaid
%%{init: {'theme': 'dark'}}%% graph TD
  A["One"] --> B["Two"]
```
EOF

  cat > "$reg_root/js_corpus/03_inline_backtick_swallow.md" <<'EOF'
```mermaid``` inline mention at start of line.

```mermaid
flowchart TD
  Broken(unquoted parens) --> end
```

```mermaid
flowchart LR
  Ok["Valid"] --> Done["End"]
```
EOF

  cat > "$reg_root/js_corpus/04_c4container.md" <<'EOF'
```mermaid
C4Container
  title Container Diagram
  Container(app, "API", "Python")
```
EOF

  cat > "$reg_root/js_corpus/05_quoted_dev_ops_pass.md" <<'EOF'
```mermaid
flowchart TD
  %% comment mentioning dev---ops
  A["dev---ops pipeline"] --> B["prod---x86"]
```
EOF

  cat > "$reg_root/js_corpus/06_unquoted_spaced_dev_ops_fail.md" <<'EOF'
```mermaid
flowchart TD
  dev ---ops
```
EOF

  cat > "$reg_root/sym_targets/broken.md" <<'EOF'
```mermaid
flowchart TD
  Bad(unquoted parens) --> end
```
EOF
  ln -s "$reg_root/sym_targets/broken.md" "$reg_root/js_corpus/07_symlink_broken.md"

  cat > "$reg_root/js_corpus/08_indented_4spaces_ignored.md" <<'EOF'
    ```mermaid
    flowchart TD
      Broken(indented) --> end
    ```

```mermaid
flowchart LR
  A["Valid"] --> B["Done"]
```
EOF

  cat > "$reg_root/js_corpus/09_unclosed_bash_fence_fail.md" <<'EOF'
```bash
echo unclosed fence swallows remaining markdown
[broken link](nonexistent.md)
EOF

  cat > "$reg_root/js_corpus/10_ic5_gitgraph_slash_fail.md" <<'EOF'
```mermaid
gitGraph
  commit
  branch feat/auth
  checkout feat/auth
  commit
```
EOF

  cat > "$reg_root/js_corpus/11_ic5_subgraph_end_fail.md" <<'EOF'
```mermaid
flowchart TD
  subgraph end
    A["Inside"]
  end
```
EOF

  cat > "$reg_root/js_corpus/12_ic5_statediagram_end_fail.md" <<'EOF'
```mermaid
stateDiagram-v2
  [*] --> end
```
EOF

  cat > "$reg_root/js_corpus/13_ic5_unquoted_colon_fail.md" <<'EOF'
```mermaid
flowchart TD
  A[Label: unquoted colon] --> B["Done"]
```
EOF

  cat > "$reg_root/js_corpus/14_ic5_valid_subgraph_end_pass.md" <<'EOF'
```mermaid
flowchart TD
  subgraph GroupA["Valid: quoted group"]
    A["Node: quoted"] --> B[Done]
  end
```
EOF

  cat > "$reg_root/js_corpus/15_ic5_numeric_id_fail.md" <<'EOF'
```mermaid
flowchart TD
  1[Unquoted: label] --> 2["Done"]
```
EOF

  cat > "$reg_root/js_corpus/16_ic5_gitgraph_switch_slash_fail.md" <<'EOF'
```mermaid
gitGraph
  commit
  branch "feat/auth"
  switch feat/auth
```
EOF

  cat > "$reg_root/js_corpus/17_ic5_unescaped_hash_fail.md" <<'EOF'
```mermaid
flowchart TD
  A["PR #1"] --> B["Done"]
```
EOF

  cat > "$reg_root/js_corpus/18_ic5_escaped_hash_entities_pass.md" <<'EOF'
```mermaid
flowchart TD
  A["PR #35;1 #quot;ok#quot; #58; #91;n#93; &#35;2"] --> B["Done"]
```
EOF

  cat > "$reg_root/js_corpus/19_ic5_dot_arrow_end_fail.md" <<'EOF'
```mermaid
flowchart TD
  A["Start"] -. label .-> end
```
EOF

  local reg_js_json="$reg_root/reg_js.json"
  local reg_js_rc=0
  set +e
  node "$JS_VALIDATOR" --root "$reg_root/js_corpus" --require-nonempty --strict-ic5 --timeout-ms "$DIAGRAM_TIMEOUT_MS" --json </dev/null > "$reg_js_json"
  reg_js_rc=$?
  set -e

  if [ "$reg_js_rc" -ne 1 ]; then
    log_fail "Mermaid regression batch expected rc=1, got rc=$reg_js_rc"
    return 1
  fi

  if ! python3 - "$reg_js_json" <<'PYEOF'
import json
import os
import sys

data = json.load(open(sys.argv[1], encoding="utf-8"))
by_file = {}
for b in data.get("blocks", []):
    by_file.setdefault(os.path.basename(b["file"]), []).append(b)

expected_fail = [
    ("01_init_multiline_graph.md", 1, None),
    ("02_init_sameline_graph.md", 1, None),
    ("04_c4container.md", 1, None),
    ("06_unquoted_spaced_dev_ops_fail.md", 1, None),
    ("07_symlink_broken.md", 1, None),
    ("09_unclosed_bash_fence_fail.md", 1, "UNCLOSED_CODE_FENCE"),
    ("10_ic5_gitgraph_slash_fail.md", 1, "IC-5"),
    ("11_ic5_subgraph_end_fail.md", 1, "IC-5"),
    ("12_ic5_statediagram_end_fail.md", 1, "IC-5"),
    ("13_ic5_unquoted_colon_fail.md", 1, "IC-5"),
    ("15_ic5_numeric_id_fail.md", 1, "IC-5"),
    ("16_ic5_gitgraph_switch_slash_fail.md", 1, "IC-5"),
    ("17_ic5_unescaped_hash_fail.md", 1, "IC-5"),
    ("19_ic5_dot_arrow_end_fail.md", 1, None),
]
for fname, cnt, err_sub in expected_fail:
    blocks = by_file.get(fname, [])
    assert len(blocks) == cnt and not blocks[0]["ok"], f"{fname} expected ok=False, got {blocks}"
    if err_sub:
        assert err_sub in (blocks[0].get("error") or ""), f"{fname} expected '{err_sub}' in error, got {blocks[0]}"

b3 = by_file.get("03_inline_backtick_swallow.md", [])
assert len(b3) == 2 and (not b3[0]["ok"]) and b3[1]["ok"], f"03_inline_backtick_swallow expected [False, True], got {b3}"

b5 = by_file.get("05_quoted_dev_ops_pass.md", [])
assert len(b5) == 1 and b5[0]["ok"], f"05_quoted_dev_ops_pass expected ok=True, got {b5}"

b8 = by_file.get("08_indented_4spaces_ignored.md", [])
assert len(b8) == 1 and b8[0]["ok"], f"08_indented_4spaces_ignored expected 1 ok=True block, got {b8}"

b14 = by_file.get("14_ic5_valid_subgraph_end_pass.md", [])
assert len(b14) == 1 and b14[0]["ok"], f"14_ic5_valid_subgraph_end_pass expected ok=True, got {b14}"

b18 = by_file.get("18_ic5_escaped_hash_entities_pass.md", [])
assert len(b18) == 1 and b18[0]["ok"], f"18_ic5_escaped_hash_entities_pass expected ok=True, got {b18}"
PYEOF
  then
    log_fail "Mermaid regression assertions failed."
    return 1
  fi
  log_info "PASS (regression): Mermaid JS suite (unclosed fence, IC-5 gitGraph switch/slash, numeric ID, unescaped #, .-> end, subgraph/stateDiagram/colon, init bypass, inline backtick swallow, C4Container, quoted/spaced ---o, symlink, 4-space indent)"

  # 2. Python validator regression suite
  if ! python3 - "$FIXTURES_DIR/valid_plan" "$PY_VALIDATOR" "$RUBRIC_FILE" "$reg_root/py_work" <<'PYEOF'
import json
import shutil
import subprocess
import sys
from pathlib import Path

valid_src = Path(sys.argv[1])
py_val = sys.argv[2]
rubric = sys.argv[3]
work_root = Path(sys.argv[4])

def stage(name: str) -> Path:
    d = work_root / name
    if d.exists():
        shutil.rmtree(d)
    shutil.copytree(valid_src, d)
    return d

def run_py(d: Path, tier: str, extra: list[str] | None = None) -> tuple[int, dict]:
    cmd = ["python3", py_val, "--root", str(d), "--tier", tier, "--rubric", rubric, "--json"]
    if extra:
        cmd.extend(extra)
    proc = subprocess.run(cmd, capture_output=True, text=True)
    return proc.returncode, json.loads(proc.stdout)

# Positive regression: localhost in code fence + double-backtick/unquoted/rubric-row Zero TODO/TBD + /gateway/bot in Cited Sources
d_pos = stage("pos_reg")
p03 = d_pos / "docs/03-antigravity-multimodel.md"
p03.write_text(p03.read_text() + '\n```python\ncfg = LocalOpenAIAgentConfig(base_url="http://localhost:11434/v1", model="qwen3")\n```\n')
p_rub = d_pos / "docs/rubric-self-check.md"
p_rub.write_text(
    p_rub.read_text().replace(
        "| R4-F21 | `docs/05-research-bibliography.md` | 2 | PASS | Consolidated bibliography and rubric parity |",
        "| R4-F21 | `docs/05-research-bibliography.md` | 2 | PASS | Zero `TODO` or `TBD` markers; consolidated bibliography |",
    )
    + '\nZero ``TODO`` or ``TBD`` markers permitted (`FAIL` if found).\nZero TODO or TBD markers permitted.\n'
)
p04 = d_pos / "docs/04-discord-control-plane.md"
p04.write_text(
    p04.read_text()
    + "\n### External Official Documentation\n\n"
    + ("Discord Antigravity Docker Redis Playwright documentation reference entry without inline brackets. " * 12)
    + "\n- [99] Discord Gateway Route Note: `/gateway/bot` endpoint\n"
)
rc, data = run_py(d_pos, "1,3,4")
assert rc == 0, f"Positive regression failed: {[r for r in data['results'] if r['status'] == 'FAIL']}"

# Negative 1: Status: `TBD` with 'check' + JSON {"check": "TODO: implement later"}
d_ph = stage("neg_ph")
p01 = d_ph / "docs/01-workflows-and-swarm.md"
p01.write_text(p01.read_text() + '\nStatus: `TBD` (requires check before release).\n```json\n{"check": "TODO: implement later"}\n```\n')
rc, data = run_py(d_ph, "1")
assert rc == 1 and any(r["rule_id"] == "T1-PLACEHOLDER" and r["status"] == "FAIL" for r in data["results"]), "T1-PLACEHOLDER bypass not caught"

# Negative 2: 8 MiB conflict in docs/02 despite 'threshold' AND in docs/04 despite 'boosted'
d_ic4 = stage("neg_ic4")
p02 = d_ic4 / "docs/02-containers-and-tdd.md"
p02.write_text(p02.read_text().replace("<= 20 MiB", "<= 8 MiB"))
rc, data = run_py(d_ic4, "3")
assert rc == 1 and any(r["rule_id"] == "T3-IC4" and r["status"] == "FAIL" for r in data["results"]), "T3-IC4 8 MiB conflict in docs/02 not caught"

d_ic4b = stage("neg_ic4b")
p04b = d_ic4b / "docs/04-discord-control-plane.md"
p04b.write_text(p04b.read_text().replace("## Cited Sources", "Default upload cap note: standard guilds reject payloads above 8 MiB.\n\n## Cited Sources"))
rc, data = run_py(d_ic4b, "3")
assert rc == 1 and any(r["rule_id"] == "T3-IC4" and r["status"] == "FAIL" for r in data["results"]), "T3-IC4 8 MiB conflict in docs/04 not caught"

# Negative 3: Unresolved [1] in docs/01 with 1. list item in docs/05
d_cite3 = stage("neg_cite3")
p01c = d_cite3 / "docs/01-workflows-and-swarm.md"
p01c.write_text(
    p01c.read_text()
    .replace("[1](https://vite.dev/guide/features.html)", "[1]")
    .replace("- [1] Vite Features & HMR: https://vite.dev/guide/features.html\n", "")
)
p05c = d_cite3 / "docs/05-research-bibliography.md"
p05c.write_text(p05c.read_text() + "\n1. Unrelated numbered bibliography item\n")
rc, data = run_py(d_cite3, "3")
assert rc == 1 and any(r["rule_id"] == "T3-CITE-03" and r["status"] == "FAIL" for r in data["results"]), "T3-CITE-03 scoping bypass not caught"

# Negative 4: Nonexistent /nonexistent/path/foo.py in ## Cited Sources
d_cite2 = stage("neg_cite2")
p01l = d_cite2 / "docs/01-workflows-and-swarm.md"
p01l.write_text(p01l.read_text() + "\n- [99] Local file: /nonexistent/path/foo.py\n")
rc, data = run_py(d_cite2, "3")
assert rc == 1 and any(r["rule_id"] == "T3-CITE-02" and r["status"] == "FAIL" for r in data["results"]), "T3-CITE-02 non-/Users path not caught"

# Negative 5: Reference-style broken anchor
d_ref = stage("neg_ref")
pr = d_ref / "README.md"
pr.write_text(pr.read_text() + "\n[Bad Ref][badref]\n\n[badref]: docs/01-workflows-and-swarm.md#nonexistent-anchor\n")
rc, data = run_py(d_ref, "1")
assert rc == 1 and any(r["rule_id"] == "T1-LINK-02" and r["status"] == "FAIL" for r in data["results"]), "T1-LINK-02 ref_defs not caught"

# Negative 6: Uncited >=80w parent H2 before H3 + uncited >=80w H4
d_c4 = stage("neg_c4")
p04c = d_c4 / "docs/04-discord-control-plane.md"
filler = " ".join(["Discord Antigravity Docker Redis system architecture detail"] * 15)
txt04 = p04c.read_text()
txt04 = txt04.replace("## Cited Sources", f"## Uncited Parent H2\n\n{filler}\n\n### Brief Child\n\nShort child prose here with enough characters to pass T1-STRUCT-03 cleanly.\n\n#### Deep Uncited H4\n\n{filler}\n\n## Cited Sources")
p04c.write_text(txt04)
rc, data = run_py(d_c4, "3")
c4_fails = [r for r in data["results"] if r["rule_id"] == "T3-CITE-04" and r["status"] == "FAIL"]
assert rc == 1 and len(c4_fails) >= 2, f"T3-CITE-04 parent H2 / H4 not caught: {c4_fails}"

# Negative 7: T4-DIAG-05 rejects crafted empty blocks: []
bad_diag = work_root / "bad_diag.json"
bad_diag.write_text(json.dumps({"total_blocks": 6, "passed_count": 6, "failed_count": 0, "passed": True, "blocks": []}))
rc, data = run_py(d_pos, "4", ["--diagrams-json", str(bad_diag)])
assert rc == 1 and any(r["rule_id"] == "T4-DIAG-05" and r["status"] == "FAIL" for r in data["results"]), "T4-DIAG-05 blocks=[] not caught"

# Negative 8: T1-STRUCT-03 rejects empty parent H2 + 1-line | A | B | table stub; T1-FEAT rejects Cited Sources keyword stuffing
d_stub = stage("neg_stub")
p01s = d_stub / "docs/01-workflows-and-swarm.md"
p01s.write_text(p01s.read_text().replace("## Cited Sources", "## Empty Parent H2\n\n### Tiny Child\n\n| A | B |\n\n## Cited Sources"))
rc, data = run_py(d_stub, "1")
assert rc == 1 and any(r["rule_id"] == "T1-STRUCT-03" and r["status"] == "FAIL" for r in data["results"]), "T1-STRUCT-03 1-line table stub not caught"

d_stuff = stage("neg_stuff")
p01k = d_stuff / "docs/01-workflows-and-swarm.md"
txt_k = p01k.read_text()
body_part, sep, cited_part = txt_k.partition("## Cited Sources")
# Flatten headings in body_part so all keywords actually live inside ## Cited Sources (no ## headings after ## Cited Sources)
flattened_body = "\n".join(line.lstrip("# ").strip() for line in body_part.splitlines())
stuff_body = "# R1 Workflows\n\n## R1-F1 to R1-F8 Iteration\n\n" + ("iteration " * 200) + "\n\n```bash\necho ok\n```\n\n```mermaid\nflowchart TD\n  A[\"x\"] --> B[\"y\"]\n```\n\n"
p01k.write_text(stuff_body + sep + "\n" + flattened_body + "\n" + cited_part)
rc, data = run_py(d_stuff, "1")
assert rc == 1 and any(r["rule_id"].startswith("T1-FEAT-") and r["status"] == "FAIL" for r in data["results"]), "T1-FEAT Cited Sources keyword stuffing not caught"

# Negative 9 (F-1): Unclosed non-Mermaid code fence triggers T1-STRUCT-04
d_unf = stage("neg_unclosed_fence")
p02u = d_unf / "docs/02-containers-and-tdd.md"
p02u.write_text(p02u.read_text() + "\n```bash\necho unclosed\n")
rc, data = run_py(d_unf, "1")
assert rc == 1 and any(r["rule_id"] == "T1-STRUCT-04" and r["status"] == "FAIL" for r in data["results"]), "T1-STRUCT-04 unclosed fence not caught"

# Negative 10 (F-2): IC-5 gitGraph unquoted slash, subgraph end, stateDiagram end, unquoted flowchart colon
d_ic5 = stage("neg_ic5")
p01i = d_ic5 / "docs/01-workflows-and-swarm.md"
p01i.write_text(
    p01i.read_text()
    + '\n```mermaid\ngitGraph\n  commit\n  branch feat/auth\n```\n'
    + '\n```mermaid\nflowchart TD\n  subgraph end\n    A[Label: unquoted colon]\n  end\n```\n'
    + '\n```mermaid\nstateDiagram-v2\n  [*] --> end\n```\n'
)
rc, data = run_py(d_ic5, "3")
ic5_fails = [r for r in data["results"] if r["rule_id"] == "T3-IC5" and r["status"] == "FAIL"]
assert rc == 1 and len(ic5_fails) >= 4, f"T3-IC5 strict rules not all caught: {ic5_fails}"

# Negative 11 (F-3): doc-local Cited Sources URL missing from docs/05 + bare root URL prefix bypass
d_bibsub = stage("neg_bibsub")
p02b = d_bibsub / "docs/02-containers-and-tdd.md"
p02b.write_text(p02b.read_text() + "\n- [99] Stale CLI Doc: https://docs.asciinema.org/manual/cli/usage/\n")
rc, data = run_py(d_bibsub, "3")
assert rc == 1 and any(r["rule_id"] == "T3-CITE-03" and r["status"] == "FAIL" for r in data["results"]), "T3-CITE-03 doc-to-05 subset parity gap not caught"

d_rooturl = stage("neg_rooturl")
p01r = d_rooturl / "docs/01-workflows-and-swarm.md"
p01r.write_text(p01r.read_text().replace("https://github.com/github/spec-kit", "https://github.com", 1))
rc, data = run_py(d_rooturl, "3")
assert rc == 1 and any(r["rule_id"] == "T3-CITE-03" and r["status"] == "FAIL" for r in data["results"]), "T3-CITE-03 bare root URL prefix bypass not caught"

# Negative 12 (F-4): Rubric Score=1 / PARTIAL downgrade
d_rub = stage("neg_rubric_partial")
prub = d_rub / "docs/rubric-self-check.md"
prub.write_text(prub.read_text().replace("| 2 | PASS |", "| 1 | PARTIAL |", 1))
rc, data = run_py(d_rub, "4")
assert rc == 1 and any(r["rule_id"] == "T4-RUBRIC-01" and r["status"] == "FAIL" for r in data["results"]), "T4-RUBRIC-01 Score=1 PARTIAL not caught"

# Negative 13 (F-5): T1-PLACEHOLDER prohibition-keyword same-line bypass + [placeholder]
d_ph2 = stage("neg_ph_bypass")
p01p = d_ph2 / "docs/01-workflows-and-swarm.md"
p01p.write_text(p01p.read_text() + "\nWe avoid complexity here; exact retry backoff is TBD.\n")
rc, data = run_py(d_ph2, "1")
assert rc == 1 and any(r["rule_id"] == "T1-PLACEHOLDER" and r["status"] == "FAIL" for r in data["results"]), "T1-PLACEHOLDER avoid...TBD bypass not caught"

d_ph3 = stage("neg_ph_bracket")
p01p3 = d_ph3 / "docs/01-workflows-and-swarm.md"
p01p3.write_text(p01p3.read_text() + "\nUse [placeholder] for now.\n")
rc, data = run_py(d_ph3, "1")
assert rc == 1 and any(r["rule_id"] == "T1-PLACEHOLDER" and r["status"] == "FAIL" for r in data["results"]), "T1-PLACEHOLDER [placeholder] not caught"

# Negative 14 (F-6 + Minor 2): 10 MiB IC4 conflict, missing track IC1, per-doc IC3 Seatbelt, T4-DIAG-03 bare swarm, T1-FEAT-08.2/09.5
d_10mib = stage("neg_10mib")
p02m = d_10mib / "docs/02-containers-and-tdd.md"
p02m.write_text(p02m.read_text().replace("<= 20 MiB", "<= 10 MiB"))
rc, data = run_py(d_10mib, "3")
assert rc == 1 and any(r["rule_id"] == "T3-IC4" and r["status"] == "FAIL" for r in data["results"]), "T3-IC4 10 MiB conflict not caught"

d_ic1t = stage("neg_ic1_track")
ptp = d_ic1t / "TECHNICAL_PLAN.md"
ptp.write_text(ptp.read_text().replace('"track":', '"stream_track":'))
rc, data = run_py(d_ic1t, "3")
assert rc == 1 and any(r["rule_id"] == "T3-IC1" and r["status"] == "FAIL" for r in data["results"]), "T3-IC1 missing track key not caught"

d_ic3s = stage("neg_ic3_seatbelt")
p03s = d_ic3s / "docs/03-antigravity-multimodel.md"
p03s.write_text(p03s.read_text().replace("Seatbelt", "HostEnv").replace("sandbox_check", "host_check"))
rc, data = run_py(d_ic3s, "3")
assert rc == 1 and any(r["rule_id"] == "T3-IC3" and r["status"] == "FAIL" for r in data["results"]), "T3-IC3 missing per-doc Seatbelt in docs/03 not caught"

d_d3 = stage("neg_diag03")
p03d = d_d3 / "docs/03-antigravity-multimodel.md"
import re as _re
p03d.write_text(_re.sub(r"```mermaid\n.*?```", "```mermaid\nC4Context\n    title Swarm Bus Context\n    System(bus, \"Swarm Bus\", \"Coordinates seats\")\n    System(gw, \"Sidecar Gateway\", \"LiteLLM\")\n    Rel(bus, gw, \"Routes\")\n```", p03d.read_text(), flags=_re.S))
rc, data = run_py(d_d3, "4")
assert rc == 1 and any(r["rule_id"] == "T4-DIAG-03" and r["status"] == "FAIL" for r in data["results"]), "T4-DIAG-03 missing Antigravity in docs/03 diagram not caught"

d_f89 = stage("neg_feat89")
p03f = d_f89 / "docs/03-antigravity-multimodel.md"
p03f.write_text(p03f.read_text().replace("omp", "custom_client"))
p04f = d_f89 / "docs/04-discord-control-plane.md"
p04f.write_text(p04f.read_text().replace("available_tags", "forum_tags"))
rc, data = run_py(d_f89, "1")
assert rc == 1 and any(r["rule_id"] == "T1-FEAT-08.2" and r["status"] == "FAIL" for r in data["results"]), "T1-FEAT-08.2 <5 seats not caught"
assert any(r["rule_id"] == "T1-FEAT-09.5" and r["status"] == "FAIL" for r in data["results"]), "T1-FEAT-09.5 missing available_tags not caught"

# Negative 15 (F-5 residual): All 6 Challenger 1 placeholder probes + copula/quoted-P2 variants
f5_probes = [
    ("f5a_comma", "We avoid complexity, exact retry backoff TBD."),
    ("f5b_comma_code", "No extra dependencies, `TBD` for retry backoff."),
    ("f5c_will_be", "We avoid latency, retry backoff will be TBD."),
    ("f5d_table_cell", "| No auth | TBD |"),
    ("f5e_for_markers", "We avoid unnecessary abstractions in transport, auth TBD for markers."),
    ("f5f_quoted_p2", 'No problem, "coming soon" in production.'),
    ("f5g_direct_quoted_p2", 'No "coming soon" in production.'),
    ("f5h_to_be_copula", "No latency; retry backoff to be TBD."),
    ("f5i_be_copula", "No latency; retry backoff be TBD."),
]
for pid, payload in f5_probes:
    d_f5 = stage(f"neg_{pid}")
    p01_f5 = d_f5 / "docs/01-workflows-and-swarm.md"
    p01_f5.write_text(p01_f5.read_text() + f"\n{payload}\n")
    rc, data = run_py(d_f5, "1")
    assert rc == 1 and any(r["rule_id"] == "T1-PLACEHOLDER" and r["status"] == "FAIL" for r in data["results"]), (
        f"T1-PLACEHOLDER F-5 probe '{pid}' bypassed: {payload}"
    )

# Negative 16 (F-6 residual): T3-IC1 docs/01 JSON missing "track": despite prose "track", T3-IC4 prior-to-Discord & TECHNICAL_PLAN 10 MiB
d_ic1_d01 = stage("neg_ic1_d01")
p01_e = d_ic1_d01 / "docs/01-workflows-and-swarm.md"
p01_e.write_text(p01_e.read_text().replace("## Cited Sources", '```json\n{"event_id": "evt_1", "stream_track": "api"}\n```\n\n## Cited Sources'))
rc, data = run_py(d_ic1_d01, "3")
assert rc == 1 and any(r["rule_id"] == "T3-IC1" and r["status"] == "FAIL" for r in data["results"]), "T3-IC1 missing JSON \"track\": in docs/01 not caught"

d_ic4_prior = stage("neg_ic4_prior")
p02_pr = d_ic4_prior / "docs/02-containers-and-tdd.md"
p02_pr.write_text(p02_pr.read_text().replace("## Cited Sources", "Enforce <= 10 MiB artifact size prior to Discord upload.\n\n## Cited Sources"))
rc, data = run_py(d_ic4_prior, "3")
assert rc == 1 and any(r["rule_id"] == "T3-IC4" and r["status"] == "FAIL" for r in data["results"]), "T3-IC4 'prior to Discord' 10 MiB conflict not caught"

d_ic4_tp = stage("neg_ic4_tp")
ptp_cap = d_ic4_tp / "TECHNICAL_PLAN.md"
ptp_cap.write_text(ptp_cap.read_text().replace("20 MiB", "10 MiB"))
rc, data = run_py(d_ic4_tp, "3")
assert rc == 1 and any(r["rule_id"] == "T3-IC4" and r["status"] == "FAIL" for r in data["results"]), "T3-IC4 TECHNICAL_PLAN 10 MiB conflict not caught"

d_ic4_sep_ok = stage("pos_ic4_sep")
p02_sep = d_ic4_sep_ok / "docs/02-containers-and-tdd.md"
p02_sep.write_text(p02_sep.read_text().replace("## Cited Sources", "Discord had a 10 MiB default cap prior to September 3, 2026 (now 20 MiB).\n\n## Cited Sources"))
rc, data = run_py(d_ic4_sep_ok, "3")
assert rc == 0, f"T3-IC4 valid 'prior to September 3, 2026' context failed: {[r for r in data['results'] if r['status'] == 'FAIL']}"

# Negative 17 (F-3 residual): T3-CITE-03 external URL inside doc.ref_def_items outside ## Cited Sources
d_ref_url = stage("neg_ref_url")
p01_ru = d_ref_url / "docs/01-workflows-and-swarm.md"
p01_ru.write_text(p01_ru.read_text().replace("## Cited Sources", "[Unverified Ref][evil]\n\n[evil]: https://evil-unverified.org/fake-doc\n\n## Cited Sources"))
rc, data = run_py(d_ref_url, "3")
assert rc == 1 and any(r["rule_id"] == "T3-CITE-03" and r["status"] == "FAIL" for r in data["results"]), "T3-CITE-03 ref_def_items unverified external URL not caught"

# Negative 18 (F-2 residual): Python T3-IC5 numeric node ID, gitGraph switch, .-> end, unescaped # inside quotes
d_ic5_r2 = stage("neg_ic5_r2")
p01_r2 = d_ic5_r2 / "docs/01-workflows-and-swarm.md"
p01_r2.write_text(
    p01_r2.read_text()
    + '\n```mermaid\nflowchart TD\n  1[Unquoted: label] --> 2["Done"]\n```\n'
    + '\n```mermaid\ngitGraph\n  commit\n  branch "feat/auth"\n  switch feat/auth\n```\n'
    + '\n```mermaid\nflowchart TD\n  A["Start"] -. label .-> end\n```\n'
    + '\n```mermaid\nflowchart TD\n  A["PR #1"] --> B["Done"]\n```\n'
)
rc, data = run_py(d_ic5_r2, "3")
ic5_r2_fails = [r for r in data["results"] if r["rule_id"] == "T3-IC5" and r["status"] == "FAIL"]
assert rc == 1 and len(ic5_r2_fails) >= 4, f"T3-IC5 F-2 residual rules not all caught: {ic5_r2_fails}"

# Negative 19 + Positive (F-4 residual): T4-RUBRIC-01 §1 summary gate table rows
d_rub_s1_bad = stage("neg_rubric_s1")
prub_s1b = d_rub_s1_bad / "docs/rubric-self-check.md"
s1_bad = "## 1. Global Acceptance Summary & Scoring Gate\n\n| Gate Metric | Target | Verified Coverage | Score | Result |\n|---|---|---|---:|---|\n| **Total Rubric Coverage** | **52 / 52 IDs** | Summary | 1 | PARTIAL |\n\n"
prub_s1b.write_text(s1_bad + prub_s1b.read_text())
rc, data = run_py(d_rub_s1_bad, "4")
assert rc == 1 and any(r["rule_id"] == "T4-RUBRIC-01" and r["status"] == "FAIL" for r in data["results"]), "T4-RUBRIC-01 §1 summary Score=1 PARTIAL not caught"

d_rub_s1_ok = stage("pos_rubric_s1")
prub_s1ok = d_rub_s1_ok / "docs/rubric-self-check.md"
s1_ok = "## 1. Global Acceptance Summary & Scoring Gate\n\n| Gate Metric | Target | Verified Coverage | Score | Result |\n|---|---|---|---:|---|\n| **Total Rubric Coverage** | **52 / 52 IDs** | Zero placeholders | **2** | **PASS** |\n\n"
prub_s1ok.write_text(s1_ok + prub_s1ok.read_text())
rc, data = run_py(d_rub_s1_ok, "4")
assert rc == 0, f"T4-RUBRIC-01 valid §1 summary bold **2**/**PASS** failed: {[r for r in data['results'] if r['status'] == 'FAIL']}"
PYEOF
  then
    log_fail "Python regression assertions failed."
    return 1
  fi
  log_info "PASS (regression): Python validator suite (F-1..F-6 + Iteration 2 F5a..F5i, IC1 track, IC4 prior/TP, CITE-03 ref_defs, IC-5 F-2 residuals, RUBRIC-01 §1 summary)"
}

preflight_deps

if [ "$MODE" = "self-test" ]; then
  run_self_tests
  exit 0
fi

if [ ! -d "$TARGET_ROOT" ]; then
  log_fail "Target deliverable root does not exist: $TARGET_ROOT"
  exit 2
fi

if [ "$TIER" = "all" ]; then
  if [ -n "$JSON_FLAG" ]; then
    run_all_tiers_json "$TARGET_ROOT"
    log_info "ALL TIERS (1-4) PASSED for $TARGET_ROOT"
  else
    run_deliverable_tier "$TARGET_ROOT" 1
    run_deliverable_tier "$TARGET_ROOT" 2
    run_deliverable_tier "$TARGET_ROOT" 3
    run_deliverable_tier "$TARGET_ROOT" 4
    log_info "ALL TIERS (1-4) PASSED for $TARGET_ROOT"
  fi
else
  run_deliverable_tier "$TARGET_ROOT" "$TIER"
  log_info "TIER $TIER PASSED for $TARGET_ROOT"
fi
