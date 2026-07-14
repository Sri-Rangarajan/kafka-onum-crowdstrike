# Produces sample CrowdStrike-shaped JSON events into the pipeline topic so you
# can validate the Kafka -> Onum -> CrowdStrike flow end to end.
# Usage:  ./scripts/produce-test.ps1 [count]

$ErrorActionPreference = "Stop"

$topic = if ($env:TOPIC_NAME) { $env:TOPIC_NAME } else { "crowdstrike-events" }
$count = if ($args[0]) { [int]$args[0] } else { 10 }

Write-Host "Producing $count test event(s) to '$topic'..."

# Build newline-delimited JSON. Each line = one Kafka record.
$lines = 1..$count | ForEach-Object {
  $ts = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
  $sev = @("Low","Medium","High","Critical")[(Get-Random -Maximum 4)]
  "{""event"":{""timestamp"":$ts,""severity"":""$sev"",""event_type"":""DetectionSummary"",""host"":""WKS-$(Get-Random -Maximum 999)"",""user"":""user$(Get-Random -Maximum 99)"",""seq"":$_}}"
}

# Pipe into the console producer running inside kafka1.
$lines -join "`n" | docker exec -i kafka1 kafka-console-producer `
  --bootstrap-server localhost:9092 `
  --topic $topic

Write-Host "Done. Sent $count event(s)."
