#!/usr/bin/env python3
"""
Kafka -> Onum HTTP Push listener bridge (Scenario 2B).

Consumes the crowdstrike-events topic and POSTs each event over HTTPS to an Onum
HTTP listener using Basic Auth (username/password). PUSH model: dials OUTBOUND to
the Onum-managed cloud endpoint, so no Distributor / tunnel / public IP is needed.

Config is read from environment variables (see the KAFKA_* / ONUM_HTTP_* block).
Runs the same whether launched on the Windows host (against the external SASL
listener) or inside the Docker network (against the internal listener). The
docker-compose `kafka-http-forwarder` service (profile: httpfwd) mounts and runs
this file.
"""
import base64
import os
import sys
import time
import urllib.error
import urllib.request

from confluent_kafka import Consumer, KafkaException, TopicPartition

# ---------------------------------------------------------------------------
# Config (env-driven)
# ---------------------------------------------------------------------------
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka1:9092,kafka2:9092,kafka3:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "crowdstrike-events")
GROUP_ID = os.getenv("KAFKA_GROUP", "onum-http-forwarder")
OFFSET_RESET = os.getenv("KAFKA_OFFSET_RESET", "earliest")

# SASL is only needed when connecting to the EXTERNAL listener (e.g. from the
# host). On the internal Docker listener (kafka1:9092) leave KAFKA_SECURITY_PROTOCOL
# unset -> PLAINTEXT, no credentials.
SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "PLAIN")
SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME", "")
SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD", "")

ONUM_HTTP_URL = os.getenv("ONUM_HTTP_URL", "")  # e.g. https://<addr>:<port>/<path>
ONUM_HTTP_USER = os.getenv("ONUM_HTTP_USER", "")
ONUM_HTTP_PASSWORD = os.getenv("ONUM_HTTP_PASSWORD", "")
# Onum "HTTP Standard Inbound" (cloud) uses an Onum-managed public TLS cert, so
# default verification works. Set ONUM_HTTP_INSECURE=1 only for debugging.
INSECURE = os.getenv("ONUM_HTTP_INSECURE", "") in ("1", "true", "yes")
HTTP_METHOD = os.getenv("ONUM_HTTP_METHOD", "POST")
HTTP_TIMEOUT = float(os.getenv("ONUM_HTTP_TIMEOUT", "15"))
MAX_RETRIES = int(os.getenv("ONUM_HTTP_MAX_RETRIES", "5"))


def log(msg):
    print(f"[http-forwarder] {msg}", flush=True)


def build_opener():
    import ssl

    if INSECURE:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return urllib.request.build_opener(urllib.request.HTTPSHandler(context=ctx))
    return urllib.request.build_opener()


def make_request(payload_bytes):
    req = urllib.request.Request(ONUM_HTTP_URL, data=payload_bytes, method=HTTP_METHOD)
    req.add_header("Content-Type", "application/json")
    if ONUM_HTTP_USER:
        token = base64.b64encode(f"{ONUM_HTTP_USER}:{ONUM_HTTP_PASSWORD}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    return req


# post_event outcomes
OK = "ok"          # delivered (2xx) -> commit + advance
RETRY = "retry"    # transient failure -> re-deliver same message (do NOT skip)
FATAL = "fatal"    # misconfiguration (auth) -> stop the bridge


def post_event(opener, payload_bytes):
    """POST one event body with retry/backoff. Returns OK / RETRY / FATAL."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = opener.open(make_request(payload_bytes), timeout=HTTP_TIMEOUT)
            code = resp.getcode()
            resp.read()
            if 200 <= code < 300:
                return OK
            log(f"non-2xx {code} (attempt {attempt}/{MAX_RETRIES})")
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", "replace")[:200]
            except Exception:
                pass
            log(f"HTTP {e.code} {e.reason} (attempt {attempt}/{MAX_RETRIES}) {body}")
            # 401/403 mean the Basic-auth creds are wrong -- retrying can't fix a
            # misconfiguration, and silently skipping would drop data. Stop instead.
            if e.code in (401, 403):
                return FATAL
        except (urllib.error.URLError, OSError) as e:
            log(f"connection error: {e} (attempt {attempt}/{MAX_RETRIES})")
        time.sleep(min(2 ** attempt, 30))
    return RETRY


def main():
    if not ONUM_HTTP_URL:
        log("ERROR: missing required env ONUM_HTTP_URL")
        log("Set ONUM_HTTP_URL (and ONUM_HTTP_USER/ONUM_HTTP_PASSWORD for Basic auth).")
        return 2

    conf = {
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": OFFSET_RESET,
        "enable.auto.commit": False,  # commit only after a successful POST
        "security.protocol": SECURITY_PROTOCOL,
    }
    if SECURITY_PROTOCOL.startswith("SASL"):
        conf.update(
            {
                "sasl.mechanism": SASL_MECHANISM,
                "sasl.username": SASL_USERNAME,
                "sasl.password": SASL_PASSWORD,
            }
        )

    consumer = Consumer(conf)
    consumer.subscribe([TOPIC])
    opener = build_opener()
    log(f"consuming {TOPIC} from {BOOTSTRAP} ({SECURITY_PROTOCOL}) as group '{GROUP_ID}'")
    log(f"forwarding to {ONUM_HTTP_URL} ({HTTP_METHOD}, "
        f"{'Basic auth' if ONUM_HTTP_USER else 'no auth'})")

    sent = 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            payload = msg.value()
            if payload is None:
                consumer.commit(msg, asynchronous=False)
                continue
            outcome = post_event(opener, payload)
            if outcome == OK:
                consumer.commit(msg, asynchronous=False)  # advance only on success
                sent += 1
                if sent % 25 == 0 or sent == 1:
                    log(f"forwarded {sent} event(s)")
            elif outcome == FATAL:
                log("FATAL: endpoint rejected auth (401/403). Fix ONUM_HTTP_USER/"
                    "PASSWORD to match the Onum listener, then restart. Stopping.")
                return 3
            else:  # RETRY -- seek back so this exact message is re-delivered, never skipped
                consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                log(f"delivery failed after {MAX_RETRIES} retries; seeking back to "
                    f"{msg.topic()}[{msg.partition()}]@{msg.offset()} to re-deliver in 5s")
                time.sleep(5)
    except KeyboardInterrupt:
        log("interrupted")
    finally:
        consumer.close()
        log(f"stopped after forwarding {sent} event(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
