#!/usr/bin/env bash
# ============================================================================
#  CPC Gateway DR Switchover — LIVE DEMO (run these steps by hand, on stage)
#
#  Everything else (clusters, certs, secrets, platform, link, gateway, client)
#  is already automated by ./deploy.sh. This script is ONLY the switchover story:
#
#    ./demo.sh 1     Produce a message  -> it lands on PRIMARY
#    ./demo.sh 2     Promote the DR topic to writable
#    ./demo.sh 3     Flip the Gateway route  Primary -> DR
#    ./demo.sh 4     Produce to the SAME endpoint -> it now lands on DR
#
#    ./demo.sh reset Put the Gateway back on Primary (to run the demo again)
#    ./demo.sh all   Run 1->4 in order, pausing between steps
#
#  The client's bootstrap NEVER changes: gw.demo.example.com:9092
# ============================================================================
set -uo pipefail

PRIMARY_CTX="${PRIMARY_CTX:-primary}"
DR_CTX="${DR_CTX:-dr}"
NS="${NS:-confluent}"
GW="${GW:-gateway-demo}"
GW_SELECTOR="${GW_SELECTOR:-app=gateway-demo}"
ROUTE_TOPIC="${TOPIC:-test_topic}"
LINK="${LINK:-primary-to-dr-cluster-link}"
BOOTSTRAP="gw.demo.example.com:9092"

c_hdr=$'\033[1;35m'; c_cmd=$'\033[0;36m'; c_ok=$'\033[1;32m'
c_warn=$'\033[1;33m'; c_err=$'\033[1;31m'; c_off=$'\033[0m'
banner(){ printf '\n%s============================================================%s\n' "$c_hdr" "$c_off"
          printf '%s  %s%s\n' "$c_hdr" "$*" "$c_off"
          printf '%s============================================================%s\n' "$c_hdr" "$c_off"; }
say(){  printf '%s%s%s\n' "$c_cmd" "$*" "$c_off"; }
ok(){   printf '%s  ✔ %s%s\n' "$c_ok" "$*" "$c_off"; }
warn(){ printf '%s  ! %s%s\n' "$c_warn" "$*" "$c_off"; }
die(){  printf '%s  x %s%s\n' "$c_err" "$*" "$c_off" >&2; exit 1; }

kp(){ kubectl --context "$PRIMARY_CTX" -n "$NS" "$@"; }
kd(){ kubectl --context "$DR_CTX" -n "$NS" "$@"; }

dr_pod(){ kd get pods -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null | grep -E '^kafka-[0-9]+$' | head -1; }
route_now(){ kp get gateway "$GW" -o jsonpath='{.spec.routes[0].streamingDomain.name}' 2>/dev/null; }

wait_gateway(){
  local i phase ready
  for i in $(seq 1 30); do
    phase="$(kp get gateway "$GW" -o jsonpath='{.status.phase}' 2>/dev/null)"
    ready="$(kp get pods -l "$GW_SELECTOR" -o jsonpath='{range .items[*]}{.status.containerStatuses[0].ready}{" "}{end}' 2>/dev/null)"
    if [ "$phase" = "RUNNING" ] && [ -n "$ready" ] && ! printf '%s' "$ready" | grep -q 'false'; then return 0; fi
    sleep 10
  done
  return 1
}

flip_route(){ # <primary|dr>
  local target="$1" bsid route
  if [ "$target" = "dr" ]; then bsid="SASL_SSL"; else bsid="PLAINTEXT"; fi
  kp patch gateway "$GW" --type json -p "[
    {\"op\":\"replace\",\"path\":\"/spec/routes/0/streamingDomain/name\",\"value\":\"$target\"},
    {\"op\":\"replace\",\"path\":\"/spec/routes/0/streamingDomain/bootstrapServerId\",\"value\":\"$bsid\"}
  ]" >/dev/null 2>&1 || die "failed to patch Gateway route"
  kp delete pod -l "$GW_SELECTOR" --wait=false >/dev/null 2>&1
  say "  (recycling Gateway pods so they reconnect...)"
  wait_gateway || warn "Gateway not confirmed RUNNING yet — check: kubectl --context $PRIMARY_CTX -n $NS get pods -l $GW_SELECTOR"
}

ensure_primary(){
  local r; r="$(route_now)"
  if [ "$r" != "primary" ]; then
    warn "Gateway is currently on '$r'. Resetting to Primary so the demo starts clean..."
    flip_route primary
  fi
}

# ----------------------------------------------------------------------------
step1(){
  banner "STEP 1 — Produce a message. It lands on PRIMARY."
  ensure_primary
  local msg; msg="from-client-$(date +%H%M%S)"
  say "Client sends to the ONE endpoint: $BOOTSTRAP  (Gateway route = primary)"
  kp exec kafka-tools -- bash -lc \
    "printf '%s\n' '$msg' | kafka-console-producer --bootstrap-server $BOOTSTRAP --producer.config /etc/kafka/client-primary/client.properties --topic $ROUTE_TOPIC" >/dev/null 2>&1
  ok "produced: '$msg'"
  say "Proof — read it straight from the PRIMARY broker:"
  local got
  got="$(kp exec kafka-0 -c kafka -- bash -lc \
    "kafka-console-consumer --bootstrap-server localhost:9071 --topic $ROUTE_TOPIC --from-beginning --timeout-ms 10000 2>/dev/null | grep -F '$msg' | head -1" 2>/dev/null)"
  [ -n "$got" ] && ok "found on PRIMARY: '$got'" || warn "not found on Primary yet (retry Step 1)"
  echo "$msg" > /tmp/cpc_demo_last_primary
}

step2(){
  banner "STEP 2 — Promote the DR topic to writable."
  local pod; pod="$(dr_pod)"; [ -n "$pod" ] || die "no DR kafka broker pod found"
  say "Until now '$ROUTE_TOPIC' on DR is a read-only mirror. Promote it:"
  local out
  out="$(kd exec "$pod" -c kafka -- bash -lc \
    "kafka-mirrors --bootstrap-server localhost:9071 --failover --link $LINK --force 2>&1" 2>&1)"
  printf '%s\n' "$out" | grep -v 'cannot find name for user ID' | sed 's/^/    /'
  local left
  left="$(kd exec "$pod" -c kafka -- bash -lc \
    "kafka-mirrors --bootstrap-server localhost:9071 --list --link $LINK 2>/dev/null" 2>/dev/null | grep -vE '^\s*$' | tr -d '\r')"
  [ -z "$left" ] && ok "'$ROUTE_TOPIC' is now WRITABLE on DR (no mirrors remain)" \
                 || warn "still listed as mirror: $left (may be transient, re-check)"
}

step3(){
  banner "STEP 3 — Flip the Gateway route: Primary -> DR."
  say "Same Gateway, same client endpoint. We only change WHERE it points."
  flip_route dr
  local r; r="$(route_now)"
  [ "$r" = "dr" ] && ok "Gateway route now serves: DR (SASL_SSL)" || die "route did not flip (still '$r')"
}

step4(){
  banner "STEP 4 — Produce to the SAME endpoint. It now lands on DR."
  local msg; msg="after-switchover-$(date +%H%M%S)"
  say "Client STILL sends to: $BOOTSTRAP  (nothing changed on the address)"
  kp exec kafka-tools -- bash -lc \
    "printf '%s\n' '$msg' | kafka-console-producer --bootstrap-server $BOOTSTRAP --producer.config /etc/kafka/client-dr/client.properties --topic $ROUTE_TOPIC" >/dev/null 2>&1
  ok "produced: '$msg'"
  say "Proof — read it straight from the DR broker:"
  local pod got; pod="$(dr_pod)"
  got="$(kd exec "$pod" -c kafka -- bash -lc \
    "kafka-console-consumer --bootstrap-server localhost:9071 --topic $ROUTE_TOPIC --from-beginning --timeout-ms 12000 2>/dev/null | grep -F '$msg' | head -1" 2>/dev/null)"
  [ -n "$got" ] && ok "found on DR: '$got'  ← traffic switched clusters, client untouched" \
               || warn "not found on DR yet — give the Gateway a few seconds and re-run Step 4"
}

reset(){
  banner "RESET — put the Gateway back on Primary"
  flip_route primary
  ok "Gateway route back on Primary. You can run the demo again from Step 1."
  warn "Real outage note: before failing back for real, resync Primary from DR (this only flips the route)."
}

pause(){ printf '\n%s-- press ENTER for the next step --%s' "$c_warn" "$c_off"; read -r _; }

case "${1:-help}" in
  1) step1 ;;
  2) step2 ;;
  3) step3 ;;
  4) step4 ;;
  all)   step1; pause; step2; pause; step3; pause; step4 ;;
  reset) reset ;;
  status) banner "Gateway currently serves: $(route_now)" ;;
  -h|--help|help)
    awk 'NR==1{next} /^#/{sub(/^# ?/,""); print; next} {exit}' "$0" ;;
  *) die "unknown step '$1'. Run  ./demo.sh --help" ;;
esac
