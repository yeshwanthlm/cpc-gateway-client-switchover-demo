#!/usr/bin/env bash
# FAILBACK: flip the Gateway route DR -> Primary once Primary is healthy again, then recycle
# the Gateway pods so they reconnect to Primary. Clients keep the SAME bootstrap.
#
# WARNING: after a real failover, writes taken on DR during the outage exist ONLY on DR.
# Resync Primary from DR (reverse the link / re-mirror) BEFORE failing back, otherwise those
# writes are lost. This script only flips the route + recycles pods — it does NOT resync data.
set -uo pipefail

PRIMARY_CTX="${PRIMARY_CTX:-primary}"
NS="${NS:-confluent}"
GW="${GW:-gateway-demo}"
GW_SELECTOR="${GW_SELECTOR:-app=gateway-demo}"
ROUTE="${ROUTE:-demo-route}"

c_info=$'\033[1;36m'; c_ok=$'\033[1;32m'; c_warn=$'\033[1;33m'; c_err=$'\033[1;31m'; c_off=$'\033[0m'
log()  { printf '%s==> %s%s\n' "$c_info" "$*" "$c_off"; }
ok()   { printf '%s    [ok] %s%s\n' "$c_ok" "$*" "$c_off"; }
warn() { printf '%s    [warn] %s%s\n' "$c_warn" "$*" "$c_off"; }
die()  { printf '%s    [error] %s%s\n' "$c_err" "$*" "$c_off" >&2; exit 1; }
kp() { kubectl --context "$PRIMARY_CTX" -n "$NS" "$@"; }

log "0/3  Preflight"
command -v kubectl >/dev/null 2>&1 || die "kubectl not found on PATH"
grep -qxF "$PRIMARY_CTX" <<<"$(kubectl config get-contexts -o name 2>/dev/null)" || die "kube context '$PRIMARY_CTX' not found"
kp get gateway "$GW" >/dev/null 2>&1 || die "Gateway '$GW' not found on primary (namespace $NS)"
ok "Gateway '$GW' present"

log "1/3  Flip Gateway route '$ROUTE': dr -> primary"
CUR="$(kp get gateway "$GW" -o jsonpath='{.spec.routes[0].streamingDomain.name}' 2>/dev/null)"
if [ "$CUR" = "primary" ]; then
  warn "route already on 'primary' — skipping patch"
else
  # Targeted JSON patch (a merge patch would drop required route fields).
  kp patch gateway "$GW" --type json -p '[
    {"op":"replace","path":"/spec/routes/0/streamingDomain/name","value":"primary"},
    {"op":"replace","path":"/spec/routes/0/streamingDomain/bootstrapServerId","value":"PLAINTEXT"}
  ]' >/dev/null 2>&1 || die "failed to patch Gateway route to primary"
  NEW="$(kp get gateway "$GW" -o jsonpath='{.spec.routes[0].streamingDomain.name}' 2>/dev/null)"
  [ "$NEW" = "primary" ] && ok "route now points at streamingDomain 'primary' (PLAINTEXT)" || die "route patch did not take (still '$NEW')"
fi

log "2/3  Recycle Gateway pods so they reconnect to Primary"
kp delete pod -l "$GW_SELECTOR" --wait=false >/dev/null 2>&1 || warn "could not delete gateway pods by selector '$GW_SELECTOR'"
for i in $(seq 1 30); do
  PHASE="$(kp get gateway "$GW" -o jsonpath='{.status.phase}' 2>/dev/null)"
  READY="$(kp get pods -l "$GW_SELECTOR" -o jsonpath='{range .items[*]}{.status.containerStatuses[0].ready}{" "}{end}' 2>/dev/null)"
  printf '    attempt %s: phase=%s pods-ready=[%s]\n' "$i" "${PHASE:-?}" "$READY"
  if [ "$PHASE" = "RUNNING" ] && [ -n "$READY" ] && ! printf '%s' "$READY" | grep -q 'false'; then
    ok "Gateway RUNNING with all pods Ready"; break
  fi
  sleep 10
  [ "$i" -eq 30 ] && warn "Gateway not confirmed RUNNING within timeout — check manually"
done

log "3/3  Status"
kp get gateway "$GW" -o wide 2>/dev/null | sed 's/^/    /'
printf '\n%sFAILBACK COMPLETE.%s Clients on gw.demo.example.com:9092 back on Primary (use client-primary: SSL).\n' "$c_ok" "$c_off"
