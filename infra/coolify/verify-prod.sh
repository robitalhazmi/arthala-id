#!/usr/bin/env bash
# =============================================================================
# Arthala ID — by Robit Al Hazmi
# Coolify Production Deployment Verification & < 1.1 GB VPS RAM Load Check
# Task 5.1 (docs/Task.md & docs/Walkthrough.md Step 3-4)
#
# Usage:
#   # Remote HTTPS & load check from your laptop:
#   bash infra/coolify/verify-prod.sh https://api.<your-coolify-domain>
#
#   # Full VPS RAM + Docker stats + load check on your Coolify VPS:
#   CHECK_VPS_RAM=1 bash infra/coolify/verify-prod.sh https://api.<your-coolify-domain>
# =============================================================================
set -euo pipefail

API_URL="${1:-${NEXT_PUBLIC_API_URL:-}}"
API_URL="${API_URL%/}"
FRONTEND_ORIGIN="${FRONTEND_ORIGIN:-https://arthala-id.robitalhazmi.workers.dev}"
LOAD_REQUESTS="${LOAD_REQUESTS:-24}"
LOAD_CONCURRENCY="${LOAD_CONCURRENCY:-4}"
MAX_VPS_USED_MIB="${MAX_VPS_USED_MIB:-1126}" # 1.1 GiB guardrail (AGENTS.md §2.1)
CHECK_VPS_RAM="${CHECK_VPS_RAM:-0}"

if [[ -z "${API_URL}" ]]; then
    echo "Usage: $0 <https://api-domain>" >&2
    exit 2
fi

echo "=== [1/4] Verifying Traefik HTTPS & Core FastAPI Endpoints (${API_URL}) ==="
for endpoint in "/health" "/v1/status" "/v1/screener?page_size=5"; do
    status_code="$(curl -sS -o /tmp/arthala_probe.out -w '%{http_code}' --max-time 15 "${API_URL}${endpoint}")"
    if [[ "${status_code}" != "200" ]]; then
        echo "ERROR: GET ${API_URL}${endpoint} returned HTTP ${status_code}" >&2
        cat /tmp/arthala_probe.out >&2 || true
        exit 1
    fi
    echo "  OK [200] ${endpoint}"
done

ticker_code="$(curl -sS -o /tmp/arthala_probe.out -w '%{http_code}' --max-time 15 "${API_URL}/v1/tickers/BBCA")"
HAS_BBCA="0"
if [[ "${ticker_code}" == "200" ]]; then
    HAS_BBCA="1"
    echo "  OK [200] /v1/tickers/BBCA"
elif [[ "${ticker_code}" == "404" ]]; then
    echo "  NOTICE [404] /v1/tickers/BBCA (Neon mart_screener_latest not synced yet — trigger etl_daily.yml)"
else
    echo "ERROR: GET ${API_URL}/v1/tickers/BBCA returned HTTP ${ticker_code}" >&2
    cat /tmp/arthala_probe.out >&2 || true
    exit 1
fi

echo "=== [2/4] Verifying Prometheus /metrics & Cloudflare Workers CORS Origin ==="
metrics_code="$(curl -sS -o /tmp/arthala_metrics.out -w '%{http_code}' --max-time 10 "${API_URL}/metrics")"
if [[ "${metrics_code}" != "200" ]] || ! grep -q "http_request" /tmp/arthala_metrics.out; then
    echo "ERROR: GET ${API_URL}/metrics did not return expected Prometheus payload (HTTP ${metrics_code})" >&2
    exit 1
fi
echo "  OK [200] /metrics"

cors_header="$(curl -sSI -X OPTIONS "${API_URL}/v1/screener" \
    -H "Origin: ${FRONTEND_ORIGIN}" \
    -H "Access-Control-Request-Method: GET" \
    | awk 'BEGIN{IGNORECASE=1} /^access-control-allow-origin:/ {gsub(/\r/, "", $2); print $2}')"
if [[ "${cors_header}" != "${FRONTEND_ORIGIN}" && "${cors_header}" != "*" ]]; then
    echo "WARNING: CORS Access-Control-Allow-Origin='${cors_header}' does not match '${FRONTEND_ORIGIN}'."
    echo "         Ensure API_CORS_ORIGINS includes ${FRONTEND_ORIGIN} in Coolify Secrets."
else
    echo "  OK CORS allows ${FRONTEND_ORIGIN}"
fi

echo "=== [3/4] Running Concurrent Load Burst (${LOAD_REQUESTS} reqs @ concurrency ${LOAD_CONCURRENCY}) ==="
seq 1 "${LOAD_REQUESTS}" | xargs -P"${LOAD_CONCURRENCY}" -I{} bash -c '
    idx="$1"
    base="$2"
    has_bbca="$3"
    case $(( idx % 4 )) in
        0) path="/health" ;;
        1) path="/v1/status" ;;
        2) path="/v1/screener?page_size=10" ;;
        *)
            if [[ "${has_bbca}" == "1" ]]; then
                path="/v1/tickers/BBCA"
            else
                path="/v1/dividends/calendar?page_size=5"
            fi
            ;;
    esac
    code="$(curl -sS -o /dev/null -w "%{http_code}" --max-time 15 "${base}${path}")"
    if [[ "${code}" != "200" ]]; then
        echo "FAIL req=${idx} ${path} -> HTTP ${code}" >&2
        exit 1
    fi
' _ {} "${API_URL}" "${HAS_BBCA}"
echo "  OK all ${LOAD_REQUESTS} concurrent requests returned HTTP 200"

echo "=== [4/4] Checking Host RAM & Container Memory Caps ==="
if [[ "${CHECK_VPS_RAM}" == "1" ]]; then
    if command -v docker >/dev/null 2>&1; then
        docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}'
    fi
    mem_total_kib="$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)"
    mem_avail_kib="$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)"
    used_mib="$(( (mem_total_kib - mem_avail_kib) / 1024 ))"
    total_mib="$(( mem_total_kib / 1024 ))"
    echo "Host RAM used under load: ${used_mib} MiB / ${total_mib} MiB (budget < ${MAX_VPS_USED_MIB} MiB)"
    if (( used_mib >= MAX_VPS_USED_MIB )); then
        echo "ERROR: VPS RAM usage ${used_mib} MiB exceeded ${MAX_VPS_USED_MIB} MiB (1.1 GiB) budget!" >&2
        exit 1
    fi
    echo "  OK VPS RAM usage is within the < 1.1 GB guardrail."
else
    echo "  Skipped host RAM check (re-run on Coolify VPS with CHECK_VPS_RAM=1 to assert < ${MAX_VPS_USED_MIB} MiB)."
fi

rm -f /tmp/arthala_probe.out /tmp/arthala_metrics.out
echo "Production Coolify verification PASSED."
