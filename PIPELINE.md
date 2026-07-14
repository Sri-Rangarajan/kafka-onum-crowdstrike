# Kafka → Onum → CrowdStrike NG-SIEM — How It Works

**Status: WORKING.** A 3-node Apache Kafka cluster streams events that are pushed
into an Onum HTTP listener, transformed by an Onum pipeline, and delivered to
CrowdStrike Falcon Next-Gen SIEM. This document explains the *working* method in
detail — the architecture, the data flow, every component, how to run it, how to
verify it, and the decisions/gotchas behind the design.

---

## 1. Architecture (what actually runs)

```
        YOUR MACHINE (Docker)                                  ONUM CLOUD                 CROWDSTRIKE
 ┌───────────────────────────────────────┐          ┌───────────────────────────┐     ┌──────────────────┐
 │  Kafka cluster (KRaft, 3 brokers)      │          │  HTTP Listener            │     │  Falcon           │
 │  kafka1/2/3   topic: crowdstrike-events│          │  POST /crowdstrike :9443  │     │  Next-Gen SIEM    │
 │                                        │          │  Basic auth (onum/•••)    │     │                   │
 │        │ INTERNAL kafka1:9092          │          │        │                  │     │  HEC ingest       │
 │        ▼ (PLAINTEXT, in-network)       │  HTTPS   │        ▼                  │     │  /services/       │
 │  ┌──────────────────────────────┐     │  POST    │  Onum Pipeline            │     │   collector       │
 │  │ kafka-http-forwarder (bridge)│ ────────────────▶ (Listener → transform →  │ ───▶│                   │
 │  │ bridge/http_forwarder.py     │     │ outbound │  Falcon NG-SIEM sink)     │     │                   │
 │  └──────────────────────────────┘     │  only    │                           │     │                   │
 └───────────────────────────────────────┘          └───────────────────────────┘     └──────────────────┘
   producer: stream.ps1 / produce-test.ps1
```

**Key property:** the bridge dials **outbound** to Onum. Nothing inbound is opened
on your side — **no tunnel, no public IP, no port-forwarding, no Onum Distributor.**

---

## 2. Data flow, step by step

1. **Produce** — `stream.ps1` (or `scripts/produce-test.ps1`) writes CrowdStrike-shaped
   JSON events into the Kafka topic `crowdstrike-events` (3 partitions).
2. **Consume** — the `kafka-http-forwarder` container consumes the topic from the
   **INTERNAL** listener `kafka1:9092` (plain, in the Docker network — no auth/TLS
   needed there) as consumer group `onum-http-forwarder`.
3. **Push** — for each event, the bridge does an HTTP `POST` to the Onum HTTP
   listener with an `Authorization: Basic` header. It **commits the Kafka offset
   only after a 2xx response** (at-least-once delivery).
4. **Ingest** — Onum's HTTP listener validates Basic auth, accepts the body as one
   event (`202 Accepted`), and hands it to the pipeline.
5. **Transform + sink** — the Onum pipeline routes the event to the **Falcon
   Next-Gen SIEM** sink (HEC ingest URL + API token).
6. **Land** — the event appears in CrowdStrike NG-SIEM search.

---

## 3. Components

| Component | Where | Role |
|---|---|---|
| **Kafka cluster** | `docker-compose.yml` (kafka1/2/3) | 3-broker KRaft cluster (no ZooKeeper). Topic `crowdstrike-events`, 3 partitions, RF=3. |
| **INTERNAL listener** | `kafka1:9092` etc. | Plain, Docker-network-only. What the bridge consumes from. |
| **EXTERNAL listener** | host `:19092/29092/39092` | SASL_PLAINTEXT/PLAIN (`onum`). For host/outside clients (used in earlier tests; not required by the bridge). |
| **The bridge** | `bridge/http_forwarder.py` | Kafka consumer → HTTPS POST with Basic auth. The heart of the integration. |
| **Bridge service** | `docker-compose.yml` service `kafka-http-forwarder`, profile `httpfwd` | Runs the bridge in a `python:3.12-slim` container that consumes `kafka1:9092`. |
| **Onum HTTP listener** | Onum cloud | Receives the POSTs (`POST /crowdstrike`, Basic auth). |
| **Onum pipeline + sink** | Onum cloud | Transforms and forwards to the Falcon NG-SIEM sink. |
| **CrowdStrike NG-SIEM** | CrowdStrike cloud | Final destination (HEC ingest). |
| **`stream.ps1`** | repo root | All-in-one: brings everything up and streams live data with a searchable marker. |

---

## 4. Why HTTP Push (the key design decision)

Onum offers two families of data inputs:

- **Pull listeners** (Apache Kafka, SQS, cloud storage, …) — Onum actively fetches
  data. The **Kafka listener is Pull**, and Pull listeners require a **self-hosted
  Onum Distributor** (a docker-compose component with `SINGLETON_LISTENER_EXECUTOR=true`
  / `KAFKA_LISTENER_EXECUTION_ENABLED`). That's an extra tenant-specific deployment,
  and if Onum's cloud had to reach the brokers it would need them internet-exposed.
- **Push listeners** (HTTP, TCP, Syslog) — *you* send data to an Onum-managed cloud
  endpoint. **Outbound only. No Distributor, no tunnel, no public IP.**

We chose **HTTP Push** because:
- It removes the Distributor + inbound-reachability problem entirely.
- Among Push listeners, **only HTTP supports username/password (Basic) auth** — the
  TCP listener is certificate-only. Basic auth was the requirement.

If HTTP Push ever needs replacing, the documented alternatives are: **TCP push**
(cert auth instead of Basic), **file + Falcon LogScale Collector**, or **Kafka →
Cribl → NG-SIEM**. (Earlier prototype compose services for these were removed to
keep the repo focused on the working path.)

---

## 5. The bridge internals (`bridge/http_forwarder.py`)

A small, dependency-light Python service (`confluent-kafka` + stdlib `urllib`):

- **Consumes** `crowdstrike-events` with `enable.auto.commit=false` — offsets are
  managed manually so nothing is marked done until it's actually delivered.
- **POSTs** each event's raw bytes as the request body with a
  `Authorization: Basic base64(user:pass)` header.
- **Delivery outcomes:**
  - `2xx` → **commit the offset**, advance. (`sent` counter increments.)
  - `401/403` → **FATAL**: wrong credentials can't be fixed by retrying and
    silently skipping would drop data, so the bridge stops with a clear message.
  - transient (connection error / 5xx / timeout) → retry with backoff up to
    `ONUM_HTTP_MAX_RETRIES`, then **`seek` back to the same offset** so the exact
    message is re-delivered — never skipped.
- **Config via env** (all overridable): `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC`,
  `KAFKA_GROUP`, `ONUM_HTTP_URL`, `ONUM_HTTP_USER`, `ONUM_HTTP_PASSWORD`,
  `ONUM_HTTP_METHOD`, `ONUM_HTTP_MAX_RETRIES`, `ONUM_HTTP_INSECURE`.
  It also supports SASL (`KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT` + creds) for
  running against the EXTERNAL listener from the host.

The `kafka-http-forwarder` compose service runs this file inside Docker, consuming
the INTERNAL listener so no SASL/TLS is involved on the Kafka hop.

---

## 6. Configuration

### `.env` (gitignored)
```
TOPIC_NAME=crowdstrike-events
# EXTERNAL-listener SASL creds (also reused as the Onum Basic-auth creds)
KAFKA_ONUM_USER=onum
KAFKA_ONUM_PASSWORD=••••••••
# Onum HTTP Push listener
ONUM_HTTP_URL=http://<your-onum-listener-host>:9443/crowdstrike
ONUM_HTTP_USER=onum
ONUM_HTTP_PASSWORD=••••••••
# CrowdStrike HEC (entered in the Onum sink, kept here for reference)
CROWDSTRIKE_HEC_URL=https://…ingest.us-2.crowdstrike.com/services/collector
CROWDSTRIKE_HEC_TOKEN=••••••••
```

### Onum HTTP listener settings (as configured)
| Field | Value |
|---|---|
| Listener type | **HTTP** ("Receive data using the HTTP protocol") — **NOT** "HTTP Pull" |
| Port | **9443** (must be in **1024–10000**) |
| Authentication type | **Basic** (username `onum` + password) |
| HTTP Method | **POST** |
| Request path | `/crowdstrike` |
| Message extraction | **Single event as body (full)** |
| TLS config fields | left blank → listener came up **plaintext HTTP** (see §9 security) |
| Success response | 202 Accepted (default) |

### Onum sink
Falcon Next-Gen SIEM sink: Instance URL =
`https://…ingest.us-2.crowdstrike.com/services/collector`, API key = the HEC token.

---

## 7. How to run

**One command (recommended):**
```powershell
.\stream.ps1                      # continuous; 5 events / 3s (Ctrl+C to stop)
.\stream.ps1 -Count 100           # send 100 then stop
.\stream.ps1 -BatchSize 20 -IntervalSeconds 1   # ~20 events/sec
```
`stream.ps1` verifies Docker, brings up the cluster, ensures the topic, reads
`ONUM_HTTP_URL`, starts the forwarder, then streams and prints live status.

**Manual / component control:**
```powershell
docker compose up -d                                   # cluster
docker compose --profile httpfwd up -d kafka-http-forwarder   # the bridge
docker compose logs -f kafka-http-forwarder            # watch it deliver
docker compose --profile ui up -d                      # kafka-ui at :8080
```

---

## 8. How to verify (trust this, not the sparkline)

1. **Live status from `stream.ps1`:** each tick shows `produced`,
   `delivered->Onum` (= produced − consumer lag), and `in-flight` (lag). `in-flight=0`
   means Onum has 2xx-acked everything produced so far.
2. **Consumer-group lag drains to 0:**
   ```
   docker exec kafka1 kafka-consumer-groups --bootstrap-server localhost:9092 \
     --describe --group onum-http-forwarder
   ```
3. **Marker search (definitive):** every `stream.ps1` run stamps a unique
   `marker` (e.g. `STREAM-20260713-210104`). Search that string in Onum and in
   NG-SIEM. This is time-window-independent and immune to the metrics lag.
4. ⚠️ **The Onum sparkline lags several minutes** behind real ingestion — a flat
   sparkline right after sending does **not** mean failure. Use the marker search.

---

## 9. Security debt (do before anything real)

The Onum listener is currently **plaintext HTTP** (the TLS config fields were left
blank, so it came up without encryption; the URL is `http://`). Basic-auth
credentials and event data therefore cross the internet unencrypted. This is fine
for a POC with synthetic data but **must be hardened**:

1. Configure the listener for **TLS** (Onum-managed cloud cert, or upload a cert),
   optionally set a client-auth method for mTLS.
2. Change `ONUM_HTTP_URL` back to **`https://…`**.
3. The bridge already verifies server TLS; for mTLS add the downloaded client cert
   in `build_opener()` (see the mTLS note in `onum/HTTP-PUSH-SETUP.md`).
4. Rotate the shared `onum` password to a dedicated Onum-only credential.

---

## 10. Troubleshooting (gotchas we actually hit)

| Symptom | Cause | Fix |
|---|---|---|
| Onum listener form has a "Request/Pagination" section | You picked **HTTP Pull** (Onum dials out to you) | Use **HTTP** ("Receive data using the HTTP protocol") instead |
| `curl`/client TLS error `WRONG_VERSION_NUMBER` / `SEC_E_INVALID_TOKEN` on `https://` | Listener is plaintext (no cert configured) | Use `http://` (or configure TLS — §9) |
| Endpoint refuses / never opens on a high port | Cloud listener ports must be **1024–10000** (the old `:20000` attempt could never work) | Choose a port in range |
| `401 Unauthorized` | Basic-auth user/pass mismatch | Match `ONUM_HTTP_USER/PASSWORD` to the listener |
| Data accepted (202) but sparkline flat | Onum metrics lag | Wait / search the marker (§8) |
| Bridge won't start: "missing ONUM_HTTP_URL" | `.env` not filled | Set `ONUM_HTTP_URL` |

---

## 11. Repo map (integration-relevant files)

- `docker-compose.yml` — Kafka cluster (`kafka1/2/3`) + `kafka-http-forwarder`
  (profile `httpfwd`) + `kafka-ui` (profile `ui`).
- `bridge/http_forwarder.py` — the Kafka→Onum HTTP bridge.
- `stream.ps1` — all-in-one runner + live streamer.
- `start.ps1` — start Docker Desktop + the cluster + seed a topic.
- `.env` / `.env.example` — configuration.
- `onum/HTTP-PUSH-SETUP.md` — step-by-step Onum listener + pipeline setup.
- `onum/reference/sink.crowdstrike-hec.json` — reference sink settings.
- `scripts/` — `create-topic.ps1`, `produce-test.ps1`, `consume.ps1`, `cluster.sh`.
