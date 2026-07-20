# CPC Gateway — DR Switchover Demo on EKS

Clients connect to **one** endpoint (`gw.demo.example.com:9092`) that never changes.
A switchover flips the CPC Gateway from the **Primary** Kafka cluster to the **DR** cluster —
clients don't reconfigure anything.

| Role        | EKS cluster  | Region      | context   |
|-------------|--------------|-------------|-----------|
| **Primary** | `cp-primary` | `us-west-2` | `primary` |
| **DR**      | `cp-dr`      | `us-east-1` | `dr`      |

---

## Quick start

Everything is driven by one script: **`./deploy.sh`**. Each command is safe to re-run.

```bash
# 1. Create the two EKS clusters (only needed once; both built in parallel, ~15-20 min, costs money)
./deploy.sh clusters

# 2. Deploy everything: Confluent Platform -> Cluster Link -> Gateway -> test client
./deploy.sh
```

That's it. Step 2 finishes by sending a message through the Gateway to prove it works.

### Demo the switchover (run these by hand, on stage)

Setup is automated. The **switchover story** is the part you show live — one step at a time —
using **`./demo.sh`**. The client's bootstrap **never changes** (`gw.demo.example.com:9092`).

```bash
./demo.sh 1        # Produce a message      -> it lands on PRIMARY
./demo.sh 2        # Promote the DR topic to writable
./demo.sh 3        # Flip the Gateway route  Primary -> DR
./demo.sh 4        # Produce to the SAME endpoint -> it now lands on DR

./demo.sh all      # run 1->4 in order, pausing between steps
./demo.sh reset    # put the Gateway back on Primary (to run the demo again)
./demo.sh status   # which cluster is the Gateway serving right now?
```

The punchline: Steps 1 and 4 send to the **identical** endpoint with the **identical** client;
only the Gateway route moved. Traffic switched clusters, the client never knew.

### Produce by hand (the raw commands `demo.sh` runs)

Same client, same bootstrap (`gw.demo.example.com:9092`) both times — the **only** difference is
`--producer.config`: `client-primary` (SSL) before the flip, `client-dr` (SASL_SSL) after it.

**Before failover — route = primary → message lands on the PRIMARY cluster:**

```bash
kubectl --context primary -n confluent exec kafka-tools -- bash -lc "
printf 'gw-msg-1\ngw-msg-2\ngw-msg-3\n' | \
kafka-console-producer \
--bootstrap-server gw.demo.example.com:9092 \
--producer.config /etc/kafka/client-primary/client.properties \
--topic test_topic"
```

**After failover — route = dr → message lands on the DR cluster:**

```bash
kubectl --context primary -n confluent exec kafka-tools -- bash -lc "
printf 'gw-msg-4\ngw-msg-5\ngw-msg-6\n' | \
kafka-console-producer \
--bootstrap-server gw.demo.example.com:9092 \
--producer.config /etc/kafka/client-dr/client.properties \
--topic test_topic"
```

Read straight from each broker to prove where the records actually landed:

```bash
# PRIMARY broker (internal listener :9071)
kubectl --context primary -n confluent exec kafka-0 -c kafka -- bash -lc "
kafka-console-consumer --bootstrap-server localhost:9071 \
--topic test_topic --from-beginning --timeout-ms 10000"

# DR broker (internal listener :9071)
kubectl --context dr -n confluent exec kafka-0 -c kafka -- bash -lc "
kafka-console-consumer --bootstrap-server localhost:9071 \
--topic test_topic --from-beginning --timeout-ms 10000"
```

### What actually changes during failover

The client changes **nothing**. The switchover is a JSON patch on the Gateway route — flip the
streaming domain from `primary` → `dr` and its bootstrap id from `PLAINTEXT` → `SASL_SSL`, then
recycle the Gateway pods so they reconnect:

```bash
kubectl --context primary -n confluent patch gateway gateway-demo --type json -p '[
  {"op":"replace","path":"/spec/routes/0/streamingDomain/name","value":"dr"},
  {"op":"replace","path":"/spec/routes/0/streamingDomain/bootstrapServerId","value":"SASL_SSL"}
]'

# recycle so the Gateway reconnects to the new upstream
kubectl --context primary -n confluent delete pod -l app=gateway-demo
```

To fail back, replace `"dr"`→`"primary"` and `"SASL_SSL"`→`"PLAINTEXT"` in the same patch.
(`./demo.sh 3` / `./demo.sh reset` do exactly this.)

> **Note — the file on disk does not change when you flip.**
> `dr-switchover/gateway/13-gateway.yaml` always shows `streamingDomain: primary` /
> `bootstrapServerId: PLAINTEXT`. That is the **baseline**, applied by `deploy.sh` so every
> deploy starts clean on Primary. The switchover is a **live `kubectl patch`** against the
> running Gateway object — it never edits the YAML. So after `./demo.sh 3` the live route is
> `dr` while the file still reads `primary`; that mismatch is expected. Check the live route
> with `./demo.sh status` (or `kubectl -n confluent get gateway gateway-demo -o jsonpath='{.spec.routes[0].streamingDomain.name}'`).
> To reset the live route to Primary: `./demo.sh reset`, `./demo.sh 1`, or re-apply via `./deploy.sh gateway`.

### When you're done

```bash
./deploy.sh cleanup    # destroys both EKS clusters
```

---

## All commands

**`./deploy.sh` — automated setup (run once, safe to re-run):**

| Command | What it does |
|---------|--------------|
| `./deploy.sh`          | Full build: platform → link → gateway → client → verify |
| `./deploy.sh clusters` | Create both EKS clusters with Terraform (both in parallel) |
| `./deploy.sh platform` | Confluent Platform (Kafka, KRaft, C3) on both clusters |
| `./deploy.sh link`     | Cross-region Cluster Link (Primary → DR) |
| `./deploy.sh gateway`  | CPC Gateway + DNS on Primary |
| `./deploy.sh client`   | Test client pod + send/receive a message |
| `./deploy.sh status`   | Show what's running and which cluster is serving |
| `./deploy.sh cleanup`  | Destroy both EKS clusters (both in parallel; drains k8s NLBs first) |
| `./deploy.sh --help`   | Show help |

**`./demo.sh` — the manual switchover (what you show live):**

| Command | What it does |
|---------|--------------|
| `./demo.sh 1`     | Produce a message → lands on PRIMARY |
| `./demo.sh 2`     | Promote the DR mirror topic to writable |
| `./demo.sh 3`     | Flip the Gateway route Primary → DR |
| `./demo.sh 4`     | Produce to the SAME endpoint → lands on DR |
| `./demo.sh all`   | Run 1→4 in order, pausing between steps |
| `./demo.sh reset` | Put the Gateway back on Primary |
| `./demo.sh status`| Which cluster is the Gateway serving right now? |

Prerequisites `deploy.sh` checks for: `aws` (logged in), `terraform`, `kubectl`, `helm`.

---

## What it builds

```
        Clients ── gw.demo.example.com:9092 (never changes) ──┐
                                                               ▼
   PRIMARY (us-west-2)                          [ CPC Gateway x3 ]  route: demo-route
   ┌──────────────────────┐                       ├─ primary (ACTIVE) → local Kafka
   │ Kafka x3 + C3        │◄──── gateway ─────────┘   dr (standby)   → DR Kafka (cross-region)
   └──────────┬───────────┘
              │ Cluster Link (mirror topics land read-only on DR)
              ▼
   DR (us-east-1)
   ┌──────────────────────┐
   │ Kafka x3 + C3        │  mirrors promoted to writable on failover
   └──────────────────────┘
```

- **Switchover** = promote DR mirror topics + flip the Gateway route + recycle Gateway pods.
- The Gateway runs in **Primary** (ideal for a Kafka-failure demo). For full region-failure
  survival, run it in DR instead (swap which streaming domain is local vs cross-region).
- After a **real** failover, resync Primary from DR before failing back — `failback` flips the
  route only, it does not move data.

## Repository layout

```
deploy.sh                      # automated setup (clusters, certs, platform, link, gateway, client)
demo.sh                        # the manual switchover you run live (steps 1-4, reset)
terraform/                     # EKS clusters (cluster-1=Primary, cluster-2=DR)
manifests/                     # base Confluent Platform (both clusters)
dr-switchover/
  cluster-linking/             # Primary -> DR link
  gateway/                     # Gateway certs, DR upstream, CR, client pod
  switchover/failover.sh|failback.sh   # scripted flip (demo.sh drives the same logic)
```
