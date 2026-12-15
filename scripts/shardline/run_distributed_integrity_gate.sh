#!/usr/bin/env bash
# Run real deployment faults with pinned old/new binaries; reject runtime skips.
set -euo pipefail
test "$#" -le 1 || { echo 'usage: run_distributed_integrity_gate.sh [OUTPUT_DIRECTORY]' >&2; exit 2; }
: "${SHARDLINE_FAKETIME_LIBRARY:?Set SHARDLINE_FAKETIME_LIBRARY to libfaketime.so.1 for the clock-skew drill}"
test -r "$SHARDLINE_FAKETIME_LIBRARY"
for tool in cargo curl docker git python3 jq sha256sum tar rg; do
    command -v "$tool" >/dev/null || { echo "Missing required verification tool: $tool" >&2; exit 1; }
done
docker info >/dev/null
# These logs are checked for exact test and skip counts below. CI may force ANSI
# colors globally, which would split the numbers from the surrounding text.
export CARGO_TERM_COLOR=never
export SHARDLINE_REQUIRE_NATIVE_CLIENTS=1
umask 077
output=${1:-distributed-integrity-results}
mkdir -p "$output"
output=$(realpath "$output")
python3 -c 'import huggingface_hub, hf_xet; import importlib.metadata as m, json; print(json.dumps({name: m.version(name) for name in ("huggingface_hub", "hf_xet")}))' \
    > "$output/native-client-versions.json"
git --version > "$output/git-version.txt"

cargo build --locked --all-features -p shardline --message-format=json \
    > "$output/current-build.json" 2> "$output/current-build.log"
current=$(jq -r 'select(.reason=="compiler-artifact" and .target.name=="shardline" and ((.target.kind | index("bin")) != null)) | .executable // empty' "$output/current-build.json")
test -x "$current"
# Freeze the current executable too: concurrent builds must not change a drill.
cp -- "$current" "$output/current-shardline"
# Non-root container drills must be able to execute this non-secret binary.
chmod 0755 "$output/current-shardline"
export CARGO_BIN_EXE_shardline="$output/current-shardline"
export SHARDLINE_CHAOS_DEPLOYMENT=1
export SHARDLINE_N_MINUS_ONE_BINARY
# Historical feature transitions and immediately preceding release cutovers
# require different predecessors. Keep both verified executables in the evidence.
fetch_baseline() {
    SHARDLINE_COMPATIBILITY_BASELINE_VERSION="$1" \
        bash scripts/shardline/fetch_compatibility_baseline.sh "$output/$1"
}
SHARDLINE_N_MINUS_ONE_BINARY=$(fetch_baseline 1.12.1)
adjacent_binary=$(fetch_baseline 1.13.0)
sha256sum "$CARGO_BIN_EXE_shardline" "$SHARDLINE_N_MINUS_ONE_BINARY" \
    "$adjacent_binary" "$SHARDLINE_FAKETIME_LIBRARY" > "$output/binaries.sha256"

deployment_args=(--locked -p shardline-server --all-features --test deployment_chaos)
cargo nextest list "${deployment_args[@]}" --message-format json > "$output/deployment-tests.json"
# Count the complete unfiltered inventory independently of nextest selection.
jq -er '[."rust-suites"[]?.testcases | keys[]] | select(length > 0) | .[]' \
    "$output/deployment-tests.json" > "$output/deployment-tests.txt"
total=$(wc -l < "$output/deployment-tests.txt")
adjacent=$(grep -cF adjacent_release "$output/deployment-tests.txt")
historical=$((total - adjacent))
(( adjacent > 0 && historical > 0 ))

# Keep private fixture and driver output out of the workflow console.
report_failed_tests() {
    rg '^\s*(FAIL|TIMEOUT|Summary)\s+\[' "$1" >&2 || true
}

run_deployment() {
    local binary=$1 filter=$2 expected=$3 excluded=$4 log=$5
    if ! SHARDLINE_N_MINUS_ONE_BINARY="$binary" cargo nextest run "${deployment_args[@]}" \
        --run-ignored all --test-threads 1 --no-fail-fast --success-output immediate \
        --failure-output immediate -E "$filter" > "$log" 2>&1; then
        report_failed_tests "$log"
        return 1
    fi
    if rg -qi 'SKIP:|SKIPPED:|skipping:|panicked at' "$log"; then
        echo 'FAIL: a deployment drill skipped or a task panicked' >&2
        return 1
    fi
    # The only nextest skips allowed are the complementary release group.
    rg "Starting $expected tests? across 1 binary" "$log" || return 1
    rg "Summary.* $expected tests? run: $expected passed( [(][0-9]+ slow[)])?, $excluded skipped" "$log"
}

deployment_failed=0
run_deployment "$SHARDLINE_N_MINUS_ONE_BINARY" 'not test(adjacent_release)' \
    "$historical" "$adjacent" "$output/deployment.log" || deployment_failed=1
run_deployment "$adjacent_binary" 'test(adjacent_release)' \
    "$adjacent" "$historical" "$output/deployment-adjacent.log" || deployment_failed=1

if ! cargo nextest run --locked -p shardline-server --all-features --test multinode_chaos \
    --run-ignored all --test-threads 1 --no-fail-fast --success-output immediate --failure-output immediate \
    > "$output/multinode.log" 2>&1; then
    report_failed_tests "$output/multinode.log"
    exit 1
fi
if rg -qi 'SKIP:|SKIPPED:|skipping:|panicked at' "$output/multinode.log"; then
    echo 'FAIL: a multi-node drill skipped or a task panicked' >&2
    exit 1
fi
expected_multinode_tests=$(cargo nextest list --locked -p shardline-server --all-features \
    --test multinode_chaos --message-format json \
    | jq -er '[."rust-suites"[]?.testcases[]?] | length')
rg "Starting ${expected_multinode_tests} tests across 1 binary" "$output/multinode.log"
rg "Summary.*${expected_multinode_tests} tests run: ${expected_multinode_tests} passed, 0 skipped" \
    "$output/multinode.log"
if (( deployment_failed )); then
    echo 'FAIL: one or more deployment release groups failed' >&2
    exit 1
fi
echo 'PASS: deployment faults, mixed-version rollback and multi-node role integrity'
