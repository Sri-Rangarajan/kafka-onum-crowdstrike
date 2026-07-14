# Kafka → Onum → CrowdStrike NG-SIEM

A 3-node Apache Kafka cluster (KRaft mode, no ZooKeeper) running on Docker
Compose. Events are **pushed** from Kafka into an Onum **HTTP listener** by a small
bridge, then routed through an Onum pipeline to **CrowdStrike Next-Gen SIEM**.

```
┌───────────────────────────────┐   HTTP POST    ┌──────────────┐      ┌──────────────────┐
│  Kafka cluster (this repo)     │   Basic auth   │    Onum      │      │  CrowdStrike      │
│  kafka1/2/3  topic:            │  (outbound)    │  HTTP        │      │  Next-Gen SIEM    │
│  crowdstrike-events            │ ─────────────▶ │  Listener →  │ ───▶ │  HEC ingest       │
│      │                         │                │  Pipeline →  │      │  /services/       │
│      ▼ kafka-http-forwarder    │                │  NG-SIEM Sink│      │   collector       │
└───────────────────────────────┘                └──────────────┘      └──────────────────┘
```

- **Kafka + bridge** — fully runnable from this repo (below).
- **Onum + CrowdStrike side** — configured in the Onum SaaS tenant.

> ✅ **This is the working method.** The `kafka-http-forwarder` bridge consumes the
> topic and **POSTs each event to an Onum HTTP listener with Basic auth** — an
> **outbound-only** connection, so **no Onum Distributor, no tunnel, no public IP,
> and no port-forwarding** are needed. Full detail: **[PIPELINE.md](PIPELINE.md)**.
> Onum listener + pipeline setup: [onum/HTTP-PUSH-SETUP.md](onum/HTTP-PUSH-SETUP.md).
>
> *(Onum's native Kafka listener is a Pull listener needing a self-hosted
> Distributor — we deliberately avoided it. See PIPELINE.md §4 for the full
> reasoning and the fallback options.)*

## Prerequisites

- Docker Desktop / Docker Engine with the Compose v2 plugin (`docker compose`).
- ~3 GB free RAM for the three brokers.

## Quick start

```powershell
# 1. Create your env file (defaults work for local testing)
Copy-Item .env.example .env

# 2. Bring up the 3-node cluster
docker compose up -d

# 3. Wait until all three brokers are healthy
docker compose ps

# 4. Create the pipeline topic (crowdstrike-events, 3 partitions, RF=3)
./scripts/create-topic.ps1

# 5. Produce sample events and confirm they land
./scripts/produce-test.ps1 20
./scripts/consume.ps1        # Ctrl+C to stop
```

### Stream all the way to Onum → CrowdStrike

Once the Onum HTTP listener + pipeline exist (see
[onum/HTTP-PUSH-SETUP.md](onum/HTTP-PUSH-SETUP.md)) and `ONUM_HTTP_URL` is set in
`.env`, one command runs the whole pipeline and streams live data through it:

```powershell
./stream.ps1                 # continuous; prints produced / delivered / in-flight
./stream.ps1 -Count 100      # send 100 then stop
```

It starts the cluster + `kafka-http-forwarder` bridge automatically and stamps each
run with a searchable marker. See **[PIPELINE.md](PIPELINE.md)** for the full
working method.

On Linux/macOS/WSL/Git Bash use `./scripts/cluster.sh {create-topic|produce|consume}` instead.

Optional web UI (topics, messages, consumer groups) at http://localhost:8080:

```powershell
docker compose --profile ui up -d
```

## Ports

| Service | Host port | Advertised as | Purpose |
|---|---|---|---|
| kafka1 EXTERNAL | 19092 | `${ADVERTISED_HOST}:19092` | client / Onum access |
| kafka2 EXTERNAL | 29092 | `${ADVERTISED_HOST}:29092` | client / Onum access |
| kafka3 EXTERNAL | 39092 | `${ADVERTISED_HOST}:39092` | client / Onum access |
| kafka-ui | 8080 | — | web UI (with `--profile ui`) |

INTERNAL (`:9092`) and CONTROLLER (`:9093`) listeners stay on the Docker network.

## Connecting Onum

Data reaches Onum via the **`kafka-http-forwarder` bridge**, which POSTs events
**outbound** to an Onum HTTP listener with Basic auth — so the brokers need **no
public exposure**. Configure `ONUM_HTTP_URL` / `ONUM_HTTP_USER` /
`ONUM_HTTP_PASSWORD` in `.env`, create the matching Onum HTTP listener + NG-SIEM
sink, then run `./stream.ps1`.

- Full working method + troubleshooting: **[PIPELINE.md](PIPELINE.md)**
- Onum listener + pipeline step-by-step: [onum/HTTP-PUSH-SETUP.md](onum/HTTP-PUSH-SETUP.md)

*(The EXTERNAL SASL listener on `:190NN` still exists for host/outside-Docker Kafka
clients and earlier tests, but the bridge does not depend on it.)*

## Cluster design notes

- **KRaft combined mode** — each node is both broker and controller; the 3 nodes
  form the metadata quorum. No ZooKeeper.
- **Fault tolerance** — internal topics and the default topic replication factor
  are 3 with `min.insync.replicas=2`, so the cluster tolerates one broker down
  without data loss on acked writes.
- **Auto topic creation is off** — topics are created explicitly (script above).

## Common operations

```powershell
docker compose ps                       # health/status
docker compose logs -f kafka1           # broker logs
docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 --list
docker compose down                     # stop (keeps data volumes)
docker compose down -v                  # stop and DELETE all data
```

## Hardening for production

The dev setup uses `PLAINTEXT`. Before exposing brokers beyond localhost:

1. Switch the EXTERNAL listener to `SASL_SSL` (map `EXTERNAL:SASL_SSL` in
   `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`), add broker keystores, and configure
   SCRAM or mTLS.
2. Give Onum a dedicated Kafka user with read-only ACLs on `crowdstrike-events`.
3. Restrict the EXTERNAL ports with a firewall to the Onum collector's source IP.
4. Store the CrowdStrike HEC token in Onum's secret store, not in plaintext.
5. Run persistent volumes on durable storage and set broker resource limits.
