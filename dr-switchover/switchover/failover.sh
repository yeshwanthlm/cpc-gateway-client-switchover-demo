#!/usr/bin/env bash
# DR FAILOVER: promote DR mirror topics to writable, then flip the Gateway route Primary -> DR.
# Clients keep the SAME bootstrap (gw.demo.example.com); only the Gateway repoints to DR.
#
# PREREQUISITE (one-time, already wired — see gateway/12-coredns-custom-primary.yaml):
#   Primary CoreDNS resolves DR advertised hostnames (kafka./b0./b1./b2.drkafka.confluent.demo)
#   to the DR NLBs. This script does NOT touch CoreDNS; it only promotes mirrors, flips the
#   route, and restarts the Gateway pods so they re-resolve DNS and reconnect to DR.
#
# Safe to re-run: mirror promotion is skipped when there are no mirror topics left; the route
# patch is skipped when already on "dr"; the Gateway pods are always cycled.
set -uo pipefail

PRIMARY_CTX="${PRIMARY_CTX:-primary}"   # us-west-2
DR_CTX="${DR_CTX:-dr}"                   # us-east-1
NS="${NS:-confluent}"
LINK="${LINK:-primary-to-dr-cluster-link}"
GW="${GW:-gateway-demo}"
GW_SELECTOR="${GW_SELECTOR:-app=gateway-demo}"
ROUTE="${ROUTE:-demo-route}"
VERIFY_TOPIC="${VERIFY_TOPIC:-test_topic}"
DO_VERIFY="${DO_VERIFY:-true}"
TOOLS_POD="${TOOLS_POD:-kafka-tools}"

c_info=$'\033[1;36m'; c_ok=$'\033[1;32m'; c_warn=$'\033[1;33m'; c_err=$'\033[1;31m'; c_off=$'\033[0m'
log()  { printf '%s==> %s%s\n' "$c_info" "$*" "$c_off"; }
ok()   { printf '%s    [ok] %s%s\n' "$c_ok" "$*" "$c_off"; }
warn() { printf '%s    [warn] %s%s\n' "$c_warn" "$*" "$c_off"; }
die()  { printf '%s    [error] %s%s\n' "$c_err" "$*" "$c_off" >&2; exit 1; }

kp() { kubectl --context "$PRIMARY_CTX" -n "$NS" "$@"; }
kd() { kubectl --context "$DR_CTX" -n "$NS" "$@"; }

########################################
log "0/5  Preflight checks"
########################################
command -v kubectl >/dev/null 2>&1 || die "kubectl not found on PATH"
CTXS="$(kubectl config get-contexts -o name 2>/dev/null)"
grep -qxF "$PRIMARY_CTX" <<<"$CTXS" || die "kube context '$PRIMARY_CTX' not found"
grep -qxF "$DR_CTX"      <<<"$CTXS" || die "kube context '$DR_CTX' not found"
kp get gateway "$GW" >/dev/null 2>&1 || die "Gateway '$GW' not found on primary (namespace $NS)"
kd get kafka kafka >/dev/null 2>&1   || die "cannot reach DR Kafka via context '$DR_CTX' — cannot fail over to a DR that is unreachable"

# Pick a live DR broker pod + its container name (don't hardcode).
DR_POD="$(kd get pods -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null | grep -E '^kafka-[0-9]+$' | head -1)"
[ -n "$DR_POD" ] || die "no DR kafka broker pod (kafka-N) found in namespace $NS"
DR_KC="$(kd get pod "$DR_POD" -o jsonpath='{.spec.containers[0].name}' 2>/dev/null)"; DR_KC="${DR_KC:-kafka}"
ok "primary Gateway '$GW' present; DR broker pod '$DR_POD' (container '$DR_KC') reachable"

########################################
log "1/5  Discover DR mirror topics on link '$LINK'"
########################################
MIRRORS="$(kd exec "$DR_POD" -c "$DR_KC" -- bash -lc \
  "kafka-mirrors --bootstrap-server localhost:9071 --list --link $LINK 2>/dev/null" \
  2>/dev/null | grep -vE '^\s*$' | tr -d '\r' | paste -sd, -)"
if [ -z "$MIRRORS" ]; then
  warn "no mirror topics found on link '$LINK' — already promoted, or link has none. Skipping promotion."
else
  ok "mirror topics to promote: $MIRRORS"
fi

########################################
log "2/5  Promote DR mirror topics to writable (failover)"
########################################
if [ -n "$MIRRORS" ]; then
  # Use --link alone (applies to ALL mirror topics of the link). The CLI rejects --topics + --link together.
  OUT="$(kd exec "$DR_POD" -c "$DR_KC" -- bash -lc \
    "kafka-mirrors --bootstrap-server localhost:9071 --link $LINK --failover --force 2>&1" 2>&1)"
  RC=$?
  printf '%s\n' "$OUT" | grep -v 'cannot find name for user ID' | sed 's/^/    /'
  if [ $RC -ne 0 ]; then
    if printf '%s' "$OUT" | grep -qiE 'not a mirror|no mirror|already|not found'; then
      warn "topics appear already promoted — continuing"
    else
      die "mirror failover failed (rc=$RC). Investigate before flipping the route."
    fi
  else
    ok "failover issued for: $MIRRORS"
  fi
  # Confirm none remain as mirrors.
  LEFT="$(kd exec "$DR_POD" -c "$DR_KC" -- bash -lc \
    "kafka-mirrors --bootstrap-server localhost:9071 --list --link $LINK 2>/dev/null" 2>/dev/null | grep -vE '^\s*$' | paste -sd, -)"
  [ -z "$LEFT" ] && ok "all mirror topics promoted (none remain)" || warn "still listed as mirrors: $LEFT (may be transient)"
fi

########################################
log "3/5  Flip Gateway route '$ROUTE': primary -> dr"
########################################
CUR="$(kp get gateway "$GW" -o jsonpath='{.spec.routes[0].streamingDomain.name}' 2>/dev/null)"
if [ "$CUR" = "dr" ]; then
  warn "Gateway route already on 'dr' — skipping patch"
else
  # Targeted JSON patch: a merge patch would replace the whole routes[] array and drop
  # required fields (endpoint, brokerIdentificationStrategy, security). Change only the 2 fields.
  kp patch gateway "$GW" --type json -p '[
    {"op":"replace","path":"/spec/routes/0/streamingDomain/name","value":"dr"},
    {"op":"replace","path":"/spec/routes/0/streamingDomain/bootstrapServerId","value":"SASL_SSL"}
  ]' >/dev/null 2>&1 || die "failed to patch Gateway route to dr"
  NEW="$(kp get gateway "$GW" -o jsonpath='{.spec.routes[0].streamingDomain.name}' 2>/dev/null)"
  [ "$NEW" = "dr" ] && ok "route now points at streamingDomain 'dr' (SASL_SSL)" || die "route patch did not take (still '$NEW')"
fi

########################################
log "4/5  Recycle Gateway pods so they re-resolve DNS and reconnect to DR"
########################################
kp delete pod -l "$GW_SELECTOR" --wait=false >/dev/null 2>&1 || warn "could not delete gateway pods by selector '$GW_SELECTOR'"
# Wait for the Gateway CR to report RUNNING again and pods Ready.
for i in $(seq 1 30); do
  PHASE="$(kp get gateway "$GW" -o jsonpath='{.status.phase}' 2>/dev/null)"
  READY="$(kp get pods -l "$GW_SELECTOR" -o jsonpath='{range .items[*]}{.status.containerStatuses[0].ready}{" "}{end}' 2>/dev/null)"
  NP="$(kp get pods -l "$GW_SELECTOR" --no-headers 2>/dev/null | wc -l | tr -d ' ')"
  printf '    attempt %s: phase=%s pods-ready=[%s]\n' "$i" "${PHASE:-?}" "$READY"
  if [ "$PHASE" = "RUNNING" ] && [ -n "$READY" ] && ! printf '%s' "$READY" | grep -q 'false'; then
    ok "Gateway RUNNING with all pods Ready"
    break
  fi
  sleep 10
  [ "$i" -eq 30 ] && warn "Gateway not confirmed RUNNING within timeout — check 'kubectl -n $NS get gateway $GW'"
done
kp get gateway "$GW" -o wide 2>/dev/null | sed 's/^/    /'

########################################
log "5/5  Verify data path through the Gateway now serves DR"
########################################
if [ "$DO_VERIFY" != "true" ]; then
  warn "DO_VERIFY=false — skipping smoke test"
else
  if ! kp get pod "$TOOLS_POD" >/dev/null 2>&1; then
    warn "client pod '$TOOLS_POD' not found — skipping smoke test"
  else
    STAMP="$(date +%s)"
    MSG="failover-check-$STAMP"
    OKV=""
    for i in $(seq 1 10); do
      kp exec "$TOOLS_POD" -- bash -lc \
        "printf '%s\n' '$MSG' | kafka-console-producer --bootstrap-server gw.demo.example.com:9092 --producer.config /etc/kafka/client-dr/client.properties --topic $VERIFY_TOPIC" >/dev/null 2>&1
      GOT="$(kp exec "$TOOLS_POD" -- bash -lc \
        "kafka-console-consumer --bootstrap-server gw.demo.example.com:9092 --consumer.config /etc/kafka/client-dr/client.properties --topic $VERIFY_TOPIC --from-beginning --timeout-ms 15000 2>/dev/null | grep -F '$MSG' | head -1" 2>/dev/null)"
      if [ -n "$GOT" ]; then OKV="yes"; break; fi
      printf '    attempt %s: gateway not serving DR yet, retrying...\n' "$i"; sleep 8
    done
    if [ -n "$OKV" ]; then
      # Prove the record really landed on DR (not primary).
      ONDR="$(kd exec "$DR_POD" -c "$DR_KC" -- bash -lc \
        "kafka-console-consumer --bootstrap-server localhost:9071 --topic $VERIFY_TOPIC --from-beginning --timeout-ms 15000 2>/dev/null | grep -F '$MSG' | head -1" 2>/dev/null)"
      [ -n "$ONDR" ] && ok "verified: record produced via gateway landed on DR ('$MSG')" \
                     || warn "record round-tripped via gateway but not confirmed directly on DR (check manually)"
    else
      die "smoke test failed: gateway did not serve $VERIFY_TOPIC via DR after retries"
    fi
  fi
fi

printf '\n%sFAILOVER COMPLETE.%s Clients on gw.demo.example.com:9092 now reach DR (use client-dr: SASL_SSL).\n' "$c_ok" "$c_off"
echo "Failback: dr-switchover/switchover/failback.sh (flip route dr -> primary; resync Primary from DR first in a real outage)."
