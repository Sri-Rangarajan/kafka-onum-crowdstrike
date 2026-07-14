# Consumes from the pipeline topic (from the beginning) to verify records are
# present. Handy for confirming producers work before Onum is wired up.
# Usage:  ./scripts/consume.ps1        (Ctrl+C to stop)

$ErrorActionPreference = "Stop"

$topic = if ($env:TOPIC_NAME) { $env:TOPIC_NAME } else { "crowdstrike-events" }

Write-Host "Consuming from '$topic' (Ctrl+C to stop)..."

docker exec -it kafka1 kafka-console-consumer `
  --bootstrap-server localhost:9092 `
  --topic $topic `
  --from-beginning
