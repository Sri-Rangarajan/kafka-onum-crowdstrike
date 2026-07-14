# Onum HTTP Push listener — setup (Scenario 2B, chosen path)

Get `crowdstrike-events` into Onum by **pushing** events to an Onum-managed HTTP
listener over HTTPS with Basic Auth. This is **outbound-only** — the bridge dials
out to Onum's cloud endpoint, so there is **no Distributor, no tunnel, no public
IP, and no executor flag** to deal with. It's also the only Push listener that
supports the username/password ("Plain") auth you want (TCP is cert-only).

Data path: `Kafka (kafka1:9092, internal) → bridge/http_forwarder.py → HTTPS POST
→ Onum HTTP listener → pipeline → Falcon Next-Gen SIEM sink`.

---

## 1. Create the HTTP listener in Onum

1. **Listeners → New listener → HTTP.** Pick the **"HTTP Standard Inbound"**
   variant — it gives TLS encryption **without requiring mTLS**, so the only
   credential the bridge needs is the username/password.
2. Because this is a cloud tenant, it becomes a **Cloud Listener**:
   - **Port must be in the range 1024–10000** (this is why the old TCP attempt on
     `:20000` could never work).
   - TLS is auto-managed by Onum; **SNI is mandatory** (our client sends it
     automatically via the hostname in the URL).
   - The **Network configuration** screen shows the **Address** and **Port** —
     copy them.
3. **Authentication type = Basic.** Set a **Username** and **Password** (store the
   password as an Onum Secret). Reuse `onum` / the value already in `.env`
   (`ONUM_HTTP_PASSWORD`) or pick new ones — just keep `.env` in sync.
4. **Method = POST**, and set a **Request path** (e.g. `/crowdstrike`).
5. **Message extraction:** start with **one event per request = whole request
   body** (simplest; matches how the bridge posts one JSON event per POST). You can
   switch to *stacked JSON* / *JSON array* later if you add batching.

Then assemble the full URL for `.env`:

```
ONUM_HTTP_URL = https://<Address>:<Port>/<Request path>
```

## 2. Build + start the pipeline in Onum

1. Connect the HTTP listener → a **Falcon Next-Gen SIEM** sink.
   - Sink needs the **Instance/API URL** and **API key** from Falcon:
     *Log management → Data onboarding → Add connection*.
   - Send format: raw or JSON (JSON recommended so fields are parsed).
2. **Publish**, then **Start Pipeline.** The listener's **ingest counter** should
   sit at 0 until the bridge starts sending.

## 3. Fill in `.env`

```
ONUM_HTTP_URL=https://<address>:<port>/<path>
ONUM_HTTP_USER=onum
ONUM_HTTP_PASSWORD=<the Basic-auth password>
```

`.env` is gitignored; secrets stay local.

## 4. Smoke test the endpoint FIRST (before wiring Kafka)

Prove the URL + auth work with a single hand-crafted POST. From the host
(PowerShell), or any machine with `curl`:

```bash
curl -sS -u "onum:<password>" \
  -H "Content-Type: application/json" \
  --data-binary '{"smoke":"test","source":"manual"}' \
  "https://<address>:<port>/<path>" -i
```

- **2xx** → endpoint + Basic auth are good; the listener's ingest counter ticks up.
- **401/403** → username/password mismatch with the listener config.
- **TLS/cert error** → the cloud listener may require the downloaded client cert
  (mTLS). Grab it from the listener's Network configuration screen and add it to
  the bridge (see "mTLS fallback" below). As a *debug-only* shortcut you can set
  `ONUM_HTTP_INSECURE=1` to skip verification.
- **Connection refused / timeout** → wrong port (must be 1024–10000) or the DNS
  endpoint hasn't finished provisioning (Onum notes up to 24–48h for new cloud
  listener DNS).

## 5. Run the bridge

**Option A — dockerized service (recommended, consumes the internal listener):**

```bash
docker compose --profile httpfwd up -d kafka-http-forwarder
docker compose logs -f kafka-http-forwarder
```

**Option B — host run (uses the EXTERNAL SASL listener):**

```bash
pip install confluent-kafka
# PowerShell:
$env:KAFKA_BOOTSTRAP="localhost:19092,localhost:29092,localhost:39092"
$env:KAFKA_SECURITY_PROTOCOL="SASL_PLAINTEXT"; $env:KAFKA_SASL_MECHANISM="PLAIN"
$env:KAFKA_SASL_USERNAME="onum"; $env:KAFKA_SASL_PASSWORD="<password>"
$env:ONUM_HTTP_URL="https://<address>:<port>/<path>"
$env:ONUM_HTTP_USER="onum"; $env:ONUM_HTTP_PASSWORD="<password>"
python bridge/http_forwarder.py
```

## 6. Verify end-to-end

1. **Bridge log:** `[http-forwarder] forwarded N event(s)`.
2. **Kafka consumption drains:**
   ```bash
   docker exec kafka1 kafka-consumer-groups --bootstrap-server localhost:9092 \
     --describe --group onum-http-forwarder
   ```
   LAG → 0 across the ~90 existing messages.
3. **Onum:** the HTTP listener's ingest counter climbs.
4. **Falcon NG-SIEM:** the events appear in search (filter by the `host` /
   `severity` fields in the sample events).

---

## mTLS fallback (only if the smoke test shows a cert requirement)

Onum's docs don't state whether a *cloud* HTTP listener forces a client cert on
top of Basic auth. If the smoke test fails the TLS handshake:

1. Download the certificate from the listener's Network configuration screen.
2. Extend `bridge/http_forwarder.py`'s `build_opener()` to load a client cert via
   an `ssl.SSLContext` (`ctx.load_cert_chain(certfile, keyfile)`), wired to new
   `ONUM_HTTP_CLIENT_CERT` / `ONUM_HTTP_CLIENT_KEY` env vars. The bridge already
   verifies server TLS, so this is a small addition.

## If HTTP Push stalls entirely — fallbacks (see the plan)

- **TCP Push (2A):** cert auth only (no username/password), valid port 1024–10000,
  real TLS+SNI — a small variant of `bridge/http_forwarder.py` that writes to a TLS
  socket instead of POSTing.
- **Bypass Onum (4B):** `Kafka → Cribl → CrowdStrike NG-SIEM` (Cribl native
  destination) so events still reach NG-SIEM.
