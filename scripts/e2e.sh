#!/usr/bin/env bash
# 端到端验证：换路成功 + 备用路单向断流（两个方向）。
# 用法: scripts/e2e.sh [base_url]
set -euo pipefail
BASE="${1:-http://127.0.0.1:8000}"

run() {
  local cut="$1"
  echo "================ backup_cut=${cut} ================"
  curl -s -X POST "${BASE}/api/drill" \
    -H 'Content-Type: application/json' \
    -d "{\"size\":1000000,\"seed\":42,\"backup_cut\":\"${cut}\"}" \
  | python3 -c "
import json, sys
r = json.load(sys.stdin)
print(' switch_result :', r['switch_result'])
print(' reason        :', r['switch_reason'])
c = r['connection']
print(' odcid c==s    :', c['original_destination_connection_id_client'] == c['original_destination_connection_id_server'],
      '(', c['original_destination_connection_id_client'], ')')
print(' stream_id     :', c['upload_stream_id'], ' migrated:', c['client_migrated_to_backup_path'],
      ' end path c/s:', c['client_active_path_at_end'], '/', c['server_active_path_at_end'])
print(' A closed      :', r['path_a_closed'], ' bytes_then:', r['bytes_received_when_path_a_closed'])
print(' body via      :', r['body_bytes_via'])
print(' pkts path A   :', r['packets']['path_a'])
print(' pkts path B   :', r['packets']['path_b'])
print(' endpoint rx   :', r['endpoint_packets_received'])
print(' sha256 match  :', r['file']['sha256_match'], r['file']['sha256_received'])
"
}

run none   # 换路成功
run up     # 备用路 客户端→服务端 断流 -> 换路失败，原路传完
run down   # 备用路 服务端→客户端 断流 -> 换路失败，原路传完
