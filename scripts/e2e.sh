#!/usr/bin/env bash
# 端到端验证：
#   1. 换路成功 + 回执按时到达（发布成品）
#   2. 备用路上行断流 -> 换路失败、原路传完、回执按时（发布成品）
#   3. 备用路下行断流 -> 换路失败、原路传完、回执按时（发布成品）
#   4. 回执迟到 -> 上传超时、不发布成品、卷中原有文件保持不变
# 用法: scripts/e2e.sh [base_url]
set -euo pipefail
BASE="${1:-http://127.0.0.1:8000}"

run() {
  local cut="$1"
  echo "================ backup_cut=${cut} ================"
  curl -s -X POST "${BASE}/api/drill" \
    -H 'Content-Type: application/json' \
    -d "{\"size\":1000000,\"seed\":42,\"backup_cut\":\"${cut}\",\"overall_timeout_s\":30}" \
  | python3 -c "
import json, sys
r = json.load(sys.stdin)
u = r['upload']
print(' upload_result :', r['upload_result'], '| published:', u['published'])
print(' switch_result :', r['switch_result'])
print(' reason        :', r['switch_reason'])
c = r['connection']
print(' odcid c==s    :', c['original_destination_connection_id_client'] == c['original_destination_connection_id_server'],
      '(', c['original_destination_connection_id_client'], ')')
print(' stream_id     :', c['upload_stream_id'], ' migrated:', c['client_migrated_to_backup_path'],
      ' end path c/s:', c['client_active_path_at_end'], '/', c['server_active_path_at_end'])
print(' A closed      :', r['switch']['path_a_closed'], ' bytes_then:', r['switch']['bytes_received_when_path_a_closed'])
print(' body via      :', r['switch']['body_bytes_via'])
print(' pkts path A   :', r['packets']['path_a'])
print(' pkts path B   :', r['packets']['path_b'])
print(' endpoint rx   :', r['endpoint_packets_received'])
print(' receipt in time / verified / confirmed:', u['receipt_within_deadline'], u['receipt_verified'], u['confirmation_received_by_server'])
print(' sha256 match  :', r['file']['sha256_match'], r['file']['sha256_received'])
"
}

late_receipt() {
  echo "================ late receipt (deadline 3s, delay 4s) ================"
  local before after
  before="$(curl -s "${BASE}/api/products")"
  curl -s -X POST "${BASE}/api/drill" \
    -H 'Content-Type: application/json' \
    -d '{"size":500000,"seed":42,"pace_ms":5,"overall_timeout_s":3,"receipt_delay_ms":4000}' \
  | python3 -c "
import json, sys
r = json.load(sys.stdin)
u = r['upload']
print(' upload_result :', r['upload_result'], '| published:', u['published'])
print(' switch_result :', r['switch_result'])
print(' receipt recv / in time / verified:', u['receipt_received'], u['receipt_within_deadline'], u['receipt_verified'])
print(' confirmation accepted:', u['confirmation_received_by_server'], '/ within grace:', u['confirmation_within_grace'])
print(' saved_to      :', r['file']['saved_to'])
"
  after="$(curl -s "${BASE}/api/products")"
  python3 - "$before" "$after" <<'PY'
import json, sys
b = {p['name'] for p in json.loads(sys.argv[1])['products']}
a = {p['name'] for p in json.loads(sys.argv[2])['products']}
assert b == a, f"late receipt changed the volume: before={b} after={a}"
print(' volume unchanged after late receipt:', len(a), 'file(s)')
PY
}

run none   # 换路成功
run up     # 备用路 客户端→服务端 断流 -> 换路失败，原路传完
run down   # 备用路 服务端→客户端 断流 -> 换路失败，原路传完
late_receipt
