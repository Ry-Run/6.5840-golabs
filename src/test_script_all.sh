#!/usr/bin/env bash
set -euo pipefail

# ===========================
# Config: expected pass counts
# ===========================
declare -A EXPECTED=(
  ["./raft1"]=28
  ["./kvraft1/rsm"]=8
  ["./kvraft1"]=22
  ["./shardkv1"]=23
)

# ===========================
# Config: max attempts
# ===========================
max_attempts="${1:-20}"   # 支持传参，例如 ./run_tests.sh 5

# ===========================
# Helper: run test and check
# ===========================
run_and_check() {
  local pkg="$1"
  local expected="$2"
  local attempt="$3"

  echo "------------------------------------------------------------"
  echo "🚀 Attempt ${attempt}/${max_attempts} | Running: go test ${pkg}"
  echo "------------------------------------------------------------"

  # ✅ 避免复用缓存：清理 test cache + 禁用 go test 缓存
  go clean -testcache

  # ✅ -count=1 表示不使用缓存结果（强制重新执行测试）
  output=$(go test -v -count=1 "${pkg}" 2>&1 | tee /dev/stderr || true)

  # 统计 PASS 数量（适配 MIT 6.824/6.5840 那种输出）
  pass_count=$(echo "$output" | grep -c "PASS" || true)

  if [[ "$pass_count" -ne "$expected" ]]; then
    echo
    echo "❌ [FAIL] ${pkg} expected PASS count=${expected}, got=${pass_count}"
    echo "🛑 Exiting immediately (fail-fast)."
    exit 1
  fi

  echo "✅ [OK] ${pkg} PASS count=${pass_count}/${expected}"
}

# ===========================
# Main
# ===========================
echo "============================================================"
echo "🧪 Starting full test suite | max_attempts=${max_attempts}"
echo "============================================================"
echo

for ((attempt=1; attempt<=max_attempts; attempt++)); do
  echo "===================="
  echo "🔁 Round ${attempt}"
  echo "===================="

  for pkg in "${!EXPECTED[@]}"; do
    run_and_check "${pkg}" "${EXPECTED[$pkg]}" "${attempt}"
    echo
  done
done

echo "============================================================"
echo "🎉 All rounds passed! (attempts=${max_attempts})"
echo "============================================================"
