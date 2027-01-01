#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Vector Informatik GmbH
#
# SPDX-License-Identifier: MIT

set -euo pipefail
cd "$(dirname "$0")"
transport=${1:-tcp}
case "$transport" in
  udp) export COMPOSE_FILE=compose.yaml:compose.udp.yaml ;;
  tcp) export COMPOSE_FILE=compose.yaml ;;
  *) echo "Usage: $0 [tcp|udp] [test|up|ps|logs|down]" >&2; exit 2 ;;
esac
if (( $# )); then shift; fi
export SILKIT_FROM=source
compose() { docker compose -p "silkit-local-$transport" "$@"; }
case "${1:-test}" in
  down|ps|logs) compose "$@"; exit ;;
  up|test) ;;
  *) echo "Usage: $0 [tcp|udp] [test|up|ps|logs|down]" >&2; exit 2 ;;
esac
compose build registry
if [[ ${1:-test} == test ]]; then
  if [[ -n $(compose ps -aq) ]]; then echo "silkit-local already exists. Use up to refresh it or down before test." >&2; exit 1; fi
  trap 'compose down' EXIT
fi
compose up -d --no-build --pull never
for ((i=0;i<60;i++)); do
  missing=()
  while IFS='|' read -r service pattern; do
    logs=$(compose logs --no-color "$service")
    if ! grep -Fq "$pattern" <<<"$logs"; then
      missing+=("$service")
    elif [[ $transport == udp ]] && ! grep -Fq "Received UDP simulation data" <<<"$logs"; then
      missing+=("$service (UDP)")
    elif [[ $transport == tcp ]] && grep -Fq "Received UDP simulation data" <<<"$logs"; then
      echo "Unexpected UDP traffic at $service" >&2
      exit 1
    fi
  done <<'CHECKS'
can-reader|Receive CAN
ethernet-reader|Receive Ethernet frame
lin-slave|status=LIN_RX
lin-slave-dynamic|status=LIN_RX
subscriber|Received GPS data
rpc-client|returned
CHECKS
  if (( ! ${#missing[@]} )); then echo "All six local SIL Kit demos communicate ($transport)."; exit 0; fi
  sleep 1
done
echo "Missing data: ${missing[*]}" >&2
exit 1
