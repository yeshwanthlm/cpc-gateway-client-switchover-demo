#!/usr/bin/env bash
# ============================================================================
#  CPC Gateway DR Switchover — one-command deployer
#
#  Just run:   ./deploy.sh
#
#  It sets up everything on two EKS clusters (Primary us-west-2, DR us-east-1):
#  Confluent Platform -> cross-region Cluster Link -> CPC Gateway -> a test client,
#  then proves a message flows through the Gateway. Every step is safe to re-run.
#
#  Other commands:
#    ./deploy.sh            full build (platform -> link -> gateway -> client + verify)
#    ./deploy.sh clusters   create the two EKS clusters with Terraform (slow, costs money)
#    ./deploy.sh failover   flip the Gateway to DR   + verify
#    ./deploy.sh failback   flip the Gateway back to Primary
#    ./deploy.sh status     show what is running
#    ./deploy.sh cleanup    destroy both EKS clusters (Terraform)
# ============================================================================
set -uo pipefail

# ---- settings (override with env vars if you must) -------------------------
PRIMARY_CTX="${PRIMARY_CTX:-primary}"
DR_CTX="${DR_CTX:-dr}"
NS="${NS:-confluent}"
CFK_VERSION="${CFK_VERSION:-0.1514.1}"
CERT_MANAGER_VERSION="${CERT_MANAGER_VERSION:-v1.15.3}"
LINK="${LINK:-primary-to-dr-cluster-link}"
TOPIC="${TOPIC:-test_topic}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ---- pretty output ---------------------------------------------------------
c_hdr=$'\033[1;35m'; c_info=$'\033[1;36m'; c_ok=$'\033[1;32m'
c_warn=$'\033[1;33m'; c_err=$'\033[1;31m'; c_off=$'\033[0m'
banner(){ printf '\n%s============================================================%s\n' "$c_hdr" "$c_off"
          printf '%s  %s%s\n' "$c_hdr" "$*" "$c_off"
          printf '%s============================================================%s\n' "$c_hdr" "$c_off"; }
step(){ printf '%s==> %s%s\n' "$c_info" "$*" "$c_off"; }
ok(){   printf '%s    [ok] %s%s\n' "$c_ok" "$*" "$c_off"; }
warn(){ printf '%s    [warn] %s%s\n' "$c_warn" "$*" "$c_off"; }
die(){  printf '%s    [error] %s%s\n' "$c_err" "$*" "$c_off" >&2; exit 1; }

kp(){ kubectl --context "$PRIMARY_CTX" -n "$NS" "$@"; }
kd(){ kubectl --context "$DR_CTX" -n "$NS" "$@"; }

# ---- small helpers ---------------------------------------------------------
need_cmd(){ command -v "$1" >/dev/null 2>&1 || die "'$1' is not installed. Please install it and re-run."; }

have_ctx(){ kubectl config get-contexts -o name 2>/dev/null | grep -qxF "$1"; }

# hostname of a LoadBalancer service; waits until AWS assigns one
lb_host(){ # <context> <svc>
  local ctx="$1" svc="$2" h="" i
  for i in $(seq 1 30); do
    h="$(kubectl --context "$ctx" -n "$NS" get svc "$svc" -o jsonpath='{.status.loadBalancer.ingress[0].hostname}' 2>/dev/null)"
    [ -n "$h" ] && { printf '%s' "$h"; return 0; }
    sleep 10
  done
  return 1
}

# replace the coredns Corefile with our block + given rewrite lines (idempotent)
patch_coredns(){ # <context> <rewrite-lines...>
  local ctx="$1"; shift
  local rewrites="" line tmp
  for line in "$@"; do rewrites+="        ${line}"$'\n'; done
  tmp="$(mktemp)"
  cat >"$tmp" <<EOF
.:53 {
    errors
    health {
        lameduck 5s
      }
    ready
${rewrites}    kubernetes cluster.local in-addr.arpa ip6.arpa {
      pods insecure
      fallthrough in-addr.arpa ip6.arpa
    }
    prometheus :9153
    forward . /etc/resolv.conf
    cache 30
    loop
    reload
    loadbalance
}
EOF
  kubectl --context "$ctx" -n kube-system create cm coredns --from-file=Corefile="$tmp" \
    --dry-run=client -o yaml | kubectl --context "$ctx" -n kube-system apply -f - >/dev/null || { rm -f "$tmp"; return 1; }
  kubectl --context "$ctx" -n kube-system rollout restart deploy/coredns >/dev/null
  rm -f "$tmp"
}

# create/update a secret from an inline file (idempotent)
apply_secret_file(){ # <context> <secret-name> <key> <file>
  kubectl --context "$1" -n "$NS" create secret generic "$2" \
    --from-file="$3=$4" --dry-run=client -o yaml | kubectl --context "$1" -n "$NS" apply -f - >/dev/null
}

# delete every LoadBalancer Service in a cluster so the AWS LB controller
# deprovisions the NLBs it created (Terraform doesn't own them). No-op if the
# context is gone. This is what prevents the subnet/IGW DependencyViolation on destroy.
drain_lb_services(){ # <context>
  local ctx="$1" svcs ns name
  have_ctx "$ctx" || return 0
  kubectl --context "$ctx" get ns >/dev/null 2>&1 || return 0
  svcs="$(kubectl --context "$ctx" get svc -A \
    -o jsonpath='{range .items[?(@.spec.type=="LoadBalancer")]}{.metadata.namespace}{" "}{.metadata.name}{"\n"}{end}' 2>/dev/null)"
  [ -n "$svcs" ] || return 0
  while read -r ns name; do
    [ -n "$name" ] || continue
    kubectl --context "$ctx" -n "$ns" delete svc "$name" --wait=false >/dev/null 2>&1
  done <<<"$svcs"
}

# VPC id recorded in a Terraform state dir (empty if none)
vpc_of(){ # <tf-dir>
  ( cd "$1" 2>/dev/null && terraform state show 'module.vpc.aws_vpc.this[0]' 2>/dev/null \
      | awk -F'"' '/^ *id /{print $2; exit}' )
}

# delete any NLBs still living in a VPC and wait for their ENIs to release
# (belt-and-suspenders in case the LB controller was already gone)
sweep_orphan_nlbs(){ # <region> <vpc-id>
  local region="$1" vpc="$2" a i left
  [ -n "$vpc" ] || return 0
  for a in $(aws elbv2 describe-load-balancers --region "$region" \
      --query "LoadBalancers[?VpcId=='$vpc'].LoadBalancerArn" --output text 2>/dev/null); do
    aws elbv2 delete-load-balancer --region "$region" --load-balancer-arn "$a" >/dev/null 2>&1
  done
  for i in $(seq 1 30); do
    left="$(aws ec2 describe-network-interfaces --region "$region" \
      --filters "Name=vpc-id,Values=$vpc" "Name=description,Values=ELB*" \
      --query 'NetworkInterfaces[].NetworkInterfaceId' --output text 2>/dev/null)"
    [ -z "$left" ] && return 0
    sleep 10
  done
  return 0
}

# drain k8s LBs, sweep orphaned NLBs, then terraform destroy for ONE cluster
destroy_one(){ # <tf-dir> <region> <context>
  local dir="$1" region="$2" ctx="$3" vpc
  drain_lb_services "$ctx"
  vpc="$(vpc_of "$dir")"
  sweep_orphan_nlbs "$region" "$vpc"
  ( cd "$dir" && terraform destroy -auto-approve )
}

# ============================================================================
#  PHASE: preflight
# ============================================================================
preflight(){
  banner "Checking your tools and connection"
  need_cmd kubectl; need_cmd helm
  ok "kubectl and helm found"
  if ! have_ctx "$PRIMARY_CTX" || ! have_ctx "$DR_CTX"; then
    warn "kube contexts '$PRIMARY_CTX' and/or '$DR_CTX' not found."
    warn "Run  ./deploy.sh clusters  first (creates the EKS clusters), or set up your kubeconfig."
    die  "Cannot continue without both cluster contexts."
  fi
  kubectl --context "$PRIMARY_CTX" get ns >/dev/null 2>&1 || die "cannot reach Primary cluster (context '$PRIMARY_CTX')"
  kubectl --context "$DR_CTX"      get ns >/dev/null 2>&1 || die "cannot reach DR cluster (context '$DR_CTX')"
  ok "both clusters reachable ('$PRIMARY_CTX' + '$DR_CTX')"
}

# ============================================================================
#  PHASE: clusters (Terraform)
# ============================================================================
clusters(){
  banner "Creating the two EKS clusters with Terraform"
  need_cmd aws; need_cmd terraform
  aws sts get-caller-identity >/dev/null 2>&1 || die "AWS credentials not configured (run 'aws configure' or set env vars)"
  warn "This creates real AWS infrastructure (~15-20 min, ~\$2,470/month while running)."
  printf '%sType "yes" to continue: %s' "$c_warn" "$c_off"; read -r reply
  [ "$reply" = "yes" ] || die "cancelled."
  step "Applying BOTH clusters in parallel (Primary us-west-2 + DR us-east-1)..."
  ( cd "$HERE/terraform/cluster-1" && terraform init -input=false && terraform apply -auto-approve ) \
      >/tmp/cpc_apply_primary.log 2>&1 & local p1=$!
  ( cd "$HERE/terraform/cluster-2" && terraform init -input=false && terraform apply -auto-approve ) \
      >/tmp/cpc_apply_dr.log 2>&1 & local p2=$!
  local rc=0
  wait "$p1" || rc=1
  wait "$p2" || rc=1
  tail -15 /tmp/cpc_apply_primary.log | sed 's/^/  [primary] /'
  tail -15 /tmp/cpc_apply_dr.log      | sed 's/^/  [dr] /'
  [ "$rc" -eq 0 ] || die "terraform apply failed — see /tmp/cpc_apply_primary.log and /tmp/cpc_apply_dr.log"
  step "Writing kube contexts"
  aws eks update-kubeconfig --name cp-primary --region us-west-2 --alias "$PRIMARY_CTX" || die "kubeconfig (primary) failed"
  aws eks update-kubeconfig --name cp-dr      --region us-east-1 --alias "$DR_CTX"      || die "kubeconfig (dr) failed"
  ok "clusters ready; contexts '$PRIMARY_CTX' + '$DR_CTX' written"
}

# ============================================================================
#  PHASE: platform (Confluent Platform on both clusters)
# ============================================================================
platform(){
  banner "Deploying Confluent Platform on both clusters"

  step "Installing the CFK operator (both clusters)"
  helm repo add confluentinc https://packages.confluent.io/helm >/dev/null 2>&1
  helm repo update >/dev/null 2>&1
  for ctx in "$PRIMARY_CTX" "$DR_CTX"; do
    helm --kube-context "$ctx" upgrade --install confluent-operator confluentinc/confluent-for-kubernetes \
      -n "$NS" --create-namespace --version "$CFK_VERSION" --set kRaftEnabled=true >/dev/null \
      || die "operator install failed on '$ctx'"
    kubectl --context "$ctx" -n "$NS" rollout status deploy/confluent-operator --timeout=300s >/dev/null \
      || die "operator not ready on '$ctx'"
  done
  ok "operator running on both clusters"

  step "Applying shared objects (CA, storage, namespace, credentials, KRaft, C3)"
  for ctx in "$PRIMARY_CTX" "$DR_CTX"; do
    kubectl --context "$ctx" apply -f "$HERE/manifests/03-namespace.yaml"      >/dev/null
    kubectl --context "$ctx" apply -f "$HERE/manifests/01-kafka-ca-pair.yaml"  >/dev/null
    kubectl --context "$ctx" apply -f "$HERE/manifests/02-storageclass.yaml"   >/dev/null
    kubectl --context "$ctx" apply -f "$HERE/manifests/04-kafka-credentials.yaml" >/dev/null
    kubectl --context "$ctx" apply -f "$HERE/manifests/06-kraftcontroller.yaml"   >/dev/null
    kubectl --context "$ctx" apply -f "$HERE/manifests/08-controlcenter.yaml"     >/dev/null
  done
  ok "shared objects applied"

  step "Applying Kafka (Primary + DR)"
  kubectl --context "$PRIMARY_CTX" apply -f "$HERE/manifests/07-kafka.yaml"    >/dev/null
  kubectl --context "$DR_CTX"      apply -f "$HERE/manifests/07-kafka-dr.yaml" >/dev/null

  step "Waiting for Kafka to come up (this can take several minutes)"
  for ctx in "$PRIMARY_CTX" "$DR_CTX"; do
    kubectl --context "$ctx" -n "$NS" wait --for=jsonpath='{.status.phase}'=RUNNING kafka/kafka --timeout=900s >/dev/null \
      || die "Kafka did not reach RUNNING on '$ctx' — check: kubectl --context $ctx -n $NS get pods"
  done
  ok "Kafka RUNNING on both clusters"

  step "Creating demo topic '$TOPIC' on Primary"
  kp exec kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9071 \
    --create --topic "$TOPIC" --partitions 3 --replication-factor 3 --if-not-exists >/dev/null 2>&1
  ok "topic '$TOPIC' ready"
}

# ============================================================================
#  PHASE: link (Cluster Linking Primary -> DR)
# ============================================================================
link(){
  banner "Setting up cross-region Cluster Linking (Primary -> DR)"

  step "Pointing DR's DNS at Primary's Kafka load balancers"
  local PB P0 P1 P2
  PB="$(lb_host "$PRIMARY_CTX" kafka-bootstrap-lb)" || die "Primary bootstrap NLB has no hostname yet"
  P0="$(lb_host "$PRIMARY_CTX" kafka-0-lb)"         || die "Primary kafka-0 NLB has no hostname yet"
  P1="$(lb_host "$PRIMARY_CTX" kafka-1-lb)"         || die "Primary kafka-1 NLB has no hostname yet"
  P2="$(lb_host "$PRIMARY_CTX" kafka-2-lb)"         || die "Primary kafka-2 NLB has no hostname yet"
  patch_coredns "$DR_CTX" \
    "rewrite name exact kafka.pkafka.confluent.demo $PB" \
    "rewrite name exact b0.pkafka.confluent.demo $P0" \
    "rewrite name exact b1.pkafka.confluent.demo $P1" \
    "rewrite name exact b2.pkafka.confluent.demo $P2" \
    || die "failed to patch DR CoreDNS"
  ok "DR DNS updated"

  step "Trusting Primary's CA on DR"
  kd apply -f "$HERE/dr-switchover/cluster-linking/01-primary-kafka-ca.yaml" >/dev/null

  step "Creating the Cluster Link"
  local CID
  CID="$(kp get kafka kafka -o jsonpath='{.status.clusterID}' 2>/dev/null)"
  [ -n "$CID" ] || die "could not read Primary clusterID"
  sed "s/clusterID:.*/clusterID: $CID/" "$HERE/dr-switchover/cluster-linking/02-cluster-link-primary-to-dr.yaml" \
    | kd apply -f - >/dev/null || die "failed to create Cluster Link"

  step "Waiting for the mirror topic to appear on DR"
  local i
  for i in $(seq 1 24); do
    if kd exec kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9071 --list 2>/dev/null | grep -qxF "$TOPIC"; then
      ok "mirror topic '$TOPIC' present on DR"; return 0
    fi
    sleep 10
  done
  warn "mirror topic not confirmed yet — check: kubectl --context $DR_CTX -n $NS get clusterlink $LINK"
}

# ============================================================================
#  PHASE: gateway (CPC Gateway on Primary)
# ============================================================================
gateway(){
  banner "Deploying the CPC Gateway on Primary"

  step "Installing cert-manager on Primary (for the Gateway's TLS cert)"
  if ! kubectl --context "$PRIMARY_CTX" get ns cert-manager >/dev/null 2>&1; then
    kubectl --context "$PRIMARY_CTX" apply -f \
      "https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml" >/dev/null \
      || die "cert-manager install failed"
  fi
  kubectl --context "$PRIMARY_CTX" -n cert-manager rollout status deploy/cert-manager-webhook --timeout=300s >/dev/null \
    || die "cert-manager not ready"
  ok "cert-manager ready"

  step "Creating Gateway TLS cert + DR upstream trust"
  kp apply -f "$HERE/dr-switchover/gateway/10-gateway-client-certs.yaml" >/dev/null
  kp wait --for=condition=Ready certificate/gateway-tls --timeout=180s >/dev/null || die "gateway-tls cert not ready"
  kp apply -f "$HERE/dr-switchover/gateway/11-dr-kafka-upstream-secrets.yaml" >/dev/null
  ok "certs ready"

  step "Applying the Gateway (route starts on Primary)"
  kp apply -f "$HERE/dr-switchover/gateway/13-gateway.yaml" >/dev/null
  kp wait --for=jsonpath='{.status.phase}'=RUNNING gateway/gateway-demo --timeout=300s >/dev/null \
    || die "Gateway did not reach RUNNING — check: kubectl --context $PRIMARY_CTX -n $NS get pods -l app=gateway-demo"
  ok "Gateway RUNNING"

  step "Pointing Primary DNS at the Gateway + DR brokers (one-time)"
  local GW DB D0 D1 D2
  GW="$(lb_host "$PRIMARY_CTX" gateway-demo-bootstrap-lb)" || die "Gateway NLB has no hostname yet"
  DB="$(lb_host "$DR_CTX" kafka-bootstrap-lb)" || die "DR bootstrap NLB has no hostname yet"
  D0="$(lb_host "$DR_CTX" kafka-0-lb)"         || die "DR kafka-0 NLB has no hostname yet"
  D1="$(lb_host "$DR_CTX" kafka-1-lb)"         || die "DR kafka-1 NLB has no hostname yet"
  D2="$(lb_host "$DR_CTX" kafka-2-lb)"         || die "DR kafka-2 NLB has no hostname yet"
  patch_coredns "$PRIMARY_CTX" \
    "rewrite name exact gw.demo.example.com $GW" \
    "rewrite name exact broker-0.gw.demo.example.com $GW" \
    "rewrite name exact broker-1.gw.demo.example.com $GW" \
    "rewrite name exact broker-2.gw.demo.example.com $GW" \
    "rewrite name exact kafka.drkafka.confluent.demo $DB" \
    "rewrite name exact b0.drkafka.confluent.demo $D0" \
    "rewrite name exact b1.drkafka.confluent.demo $D1" \
    "rewrite name exact b2.drkafka.confluent.demo $D2" \
    || die "failed to patch Primary CoreDNS"
  ok "Primary DNS updated (Gateway endpoint: gw.demo.example.com -> $GW)"
}

# ============================================================================
#  PHASE: client (test pod + secrets)
# ============================================================================
client(){
  banner "Setting up the test client"

  step "Building the client truststore + configs"
  local ca; ca="$(mktemp)"
  kp get secret gateway-tls -o jsonpath='{.data.ca\.crt}' | base64 -d > "$ca" || die "could not export Gateway CA"
  apply_secret_file "$PRIMARY_CTX" gateway-truststore ca.pem "$ca"
  rm -f "$ca"

  local cp cdr; cp="$(mktemp)"; cdr="$(mktemp)"
  cat >"$cp" <<'EOF'
bootstrap.servers=gw.demo.example.com:9092
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/etc/kafka/tls/ca.pem
ssl.endpoint.identification.algorithm=https
EOF
  cat >"$cdr" <<'EOF'
bootstrap.servers=gw.demo.example.com:9092
security.protocol=SASL_SSL
ssl.truststore.type=PEM
ssl.truststore.location=/etc/kafka/tls/ca.pem
ssl.endpoint.identification.algorithm=https
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
EOF
  apply_secret_file "$PRIMARY_CTX" client-primary client.properties "$cp"
  apply_secret_file "$PRIMARY_CTX" client-dr      client.properties "$cdr"
  rm -f "$cp" "$cdr"
  ok "client secrets ready"

  step "Starting the client pod"
  kp delete pod kafka-tools --ignore-not-found >/dev/null 2>&1
  kp apply -f "$HERE/dr-switchover/gateway/14-kafka-tools-pod.yaml" >/dev/null
  kp wait --for=condition=Ready pod/kafka-tools --timeout=180s >/dev/null || die "client pod not ready"
  ok "client pod running"
}

# ============================================================================
#  PHASE: verify (produce/consume through the Gateway on Primary)
# ============================================================================
verify_primary(){
  banner "Verifying: message flows through the Gateway (served by Primary)"
  local stamp msg got
  stamp="$(date +%s)"; msg="hello-primary-$stamp"
  step "Producing 3 messages via gw.demo.example.com"
  kp exec kafka-tools -- bash -lc \
    "printf '%s\n%s\n%s\n' '$msg-1' '$msg-2' '$msg-3' | kafka-console-producer --bootstrap-server gw.demo.example.com:9092 --producer.config /etc/kafka/client-primary/client.properties --topic $TOPIC" >/dev/null 2>&1
  step "Consuming them back"
  got="$(kp exec kafka-tools -- bash -lc \
    "kafka-console-consumer --bootstrap-server gw.demo.example.com:9092 --consumer.config /etc/kafka/client-primary/client.properties --topic $TOPIC --from-beginning --timeout-ms 15000 2>/dev/null | grep -c '$msg'" 2>/dev/null)"
  if [ "${got:-0}" -ge 3 ]; then
    ok "round-trip OK ($got messages) — the Gateway is serving Primary"
  else
    warn "did not see all 3 messages back (got ${got:-0}) — check the Gateway pods/logs"
  fi
}

# ============================================================================
#  PHASE: failover / failback / status / cleanup
# ============================================================================
do_failover(){ banner "Failover: flipping the Gateway to DR"; "$HERE/dr-switchover/switchover/failover.sh"; }
do_failback(){ banner "Failback: flipping the Gateway to Primary"; "$HERE/dr-switchover/switchover/failback.sh"; }

status(){
  banner "Current status"
  local route
  route="$(kp get gateway gateway-demo -o jsonpath='{.spec.routes[0].streamingDomain.name}' 2>/dev/null)"
  printf '  Gateway route currently serves: %s%s%s\n' "$c_ok" "${route:-unknown}" "$c_off"
  echo; echo "  Primary Kafka/Gateway:"; kp get kafka,gateway 2>/dev/null | sed 's/^/    /'
  echo; echo "  DR Kafka + Cluster Link:"; kd get kafka,clusterlink 2>/dev/null | sed 's/^/    /'
  echo; echo "  Gateway endpoint: gw.demo.example.com:9092 (unchanged across failover/failback)"
}

cleanup(){
  banner "Destroying both EKS clusters"
  need_cmd terraform; need_cmd aws
  warn "This permanently deletes both clusters and all data on them."
  printf '%sType "destroy" to confirm: %s' "$c_warn" "$c_off"; read -r reply
  [ "$reply" = "destroy" ] || die "cancelled."
  step "Draining Kubernetes load balancers + destroying BOTH clusters in parallel..."
  step "(this releases the NLB ENIs first, so subnets/IGW don't hit DependencyViolation)"
  destroy_one "$HERE/terraform/cluster-1" us-west-2 "$PRIMARY_CTX" >/tmp/cpc_destroy_primary.log 2>&1 & local p1=$!
  destroy_one "$HERE/terraform/cluster-2" us-east-1 "$DR_CTX"      >/tmp/cpc_destroy_dr.log      2>&1 & local p2=$!
  local rc=0
  wait "$p1" || rc=1
  wait "$p2" || rc=1
  tail -20 /tmp/cpc_destroy_primary.log | sed 's/^/  [primary] /'
  tail -20 /tmp/cpc_destroy_dr.log      | sed 's/^/  [dr] /'
  [ "$rc" -eq 0 ] || die "one or both destroys failed — see /tmp/cpc_destroy_*.log, then re-run './deploy.sh cleanup'"
  ok "both clusters destroyed"
}

# ============================================================================
#  main
# ============================================================================
final_summary(){
  banner "ALL DONE"
  printf '%s  Clients connect to:  gw.demo.example.com:9092  (this never changes)%s\n' "$c_ok" "$c_off"
  echo   "  Try the switchover:"
  echo   "    ./deploy.sh failover   # move traffic to DR"
  echo   "    ./deploy.sh failback   # move traffic back to Primary"
  echo   "    ./deploy.sh status     # see which cluster is serving"
}

case "${1:-all}" in
  all)      preflight; platform; link; gateway; client; verify_primary; final_summary ;;
  clusters) clusters ;;
  platform) preflight; platform ;;
  link)     preflight; link ;;
  gateway)  preflight; gateway ;;
  client)   preflight; client; verify_primary ;;
  verify)   preflight; verify_primary ;;
  failover) preflight; do_failover ;;
  failback) preflight; do_failback ;;
  status)   preflight; status ;;
  cleanup)  cleanup ;;
  -h|--help|help)
    awk 'NR==1{next} /^#/{sub(/^# ?/,""); print; next} {exit}' "$0" ;;
  *) die "unknown command '$1'. Run  ./deploy.sh --help" ;;
esac
