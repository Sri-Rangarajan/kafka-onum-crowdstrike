<#
.SYNOPSIS
  All-in-one: stream live data through the whole pipeline
  Kafka -> kafka-http-forwarder -> Onum HTTP listener -> CrowdStrike NG-SIEM.

.DESCRIPTION
  One command does everything:
    1. Verifies Docker is running.
    2. Brings the 3-broker Kafka cluster up (if not already healthy).
    3. Ensures the topic exists.
    4. Reads ONUM_HTTP_URL from .env and starts the kafka-http-forwarder
       (the bridge that POSTs each event to Onum with Basic auth).
    5. Continuously produces fresh CrowdStrike-shaped events into the topic and
       shows them flowing: produced count, live consumer-group lag (forwarder
       keeping up), and the forwarder's delivered count.
  Every run stamps events with a unique MARKER so you can search for exactly this
  run's data in Onum / NG-SIEM instead of trusting the (delayed) sparkline.

.PARAMETER Count
  Total events to produce, then stop. 0 (default) = stream forever until Ctrl+C.

.PARAMETER BatchSize
  Events produced per tick. Default 5.

.PARAMETER IntervalSeconds
  Seconds between ticks. Default 2.

.EXAMPLE
  ./stream.ps1                       # stream forever, 5 events every 2s
  ./stream.ps1 -Count 100            # send 100 events then stop
  ./stream.ps1 -BatchSize 20 -IntervalSeconds 1
#>
[CmdletBinding()]
param(
  [int]$Count = 0,
  [int]$BatchSize = 5,
  [int]$IntervalSeconds = 2
)

$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

function Say($msg, $color = "Gray") { Write-Host $msg -ForegroundColor $color }
function Step($msg) { Write-Host "==> $msg" -ForegroundColor Cyan }

$topic = if ($env:TOPIC_NAME) { $env:TOPIC_NAME } else { "crowdstrike-events" }
$group = "onum-http-forwarder"
$marker = "STREAM-" + (Get-Date -Format "yyyyMMdd-HHmmss")

Write-Host ""
Write-Host "  Kafka -> Onum -> CrowdStrike : live stream" -ForegroundColor White
Write-Host "  ------------------------------------------" -ForegroundColor DarkGray
Say  "  topic   : $topic"
Say  "  marker  : $marker   (search this in Onum / NG-SIEM)"
Say  "  rate    : $BatchSize events / ${IntervalSeconds}s"
Say  ("  total   : " + $(if ($Count -gt 0) { "$Count then stop" } else { "continuous (Ctrl+C to stop)" }))
Write-Host ""

# --- 1. Docker ---------------------------------------------------------------
Step "Checking Docker..."
docker info *> $null
if ($LASTEXITCODE -ne 0) { Say "Docker isn't running. Start Docker Desktop and retry." Red; exit 1 }

# --- 2. Cluster --------------------------------------------------------------
Step "Ensuring the Kafka cluster is up..."
$healthy = (docker compose ps --format '{{.Name}} {{.Status}}' 2>$null | Select-String -Pattern 'kafka[123].*healthy').Count
if ($healthy -lt 3) {
  Say "  brokers not all healthy ($healthy/3) - starting them..."
  docker compose up -d kafka1 kafka2 kafka3 | Out-Null
  for ($i = 1; $i -le 24; $i++) {
    Start-Sleep -Seconds 5
    $healthy = (docker compose ps --format '{{.Name}} {{.Status}}' 2>$null | Select-String -Pattern 'kafka[123].*healthy').Count
    Say "  waiting for brokers... $healthy/3 healthy"
    if ($healthy -ge 3) { break }
  }
  if ($healthy -lt 3) { Say "Brokers did not become healthy. Check 'docker compose logs kafka1'." Red; exit 1 }
}
Say "  brokers: 3/3 healthy" Green

# --- 3. Topic ----------------------------------------------------------------
Step "Ensuring topic '$topic' exists..."
docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 --describe --topic $topic *> $null
if ($LASTEXITCODE -ne 0) {
  Say "  creating topic..."
  docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 --create --topic $topic --partitions 3 --replication-factor 3 | Out-Null
}
Say "  topic ready" Green

# --- 4. Onum URL + forwarder -------------------------------------------------
Step "Checking Onum endpoint + forwarder..."
$onumUrl = $null
if (Test-Path ".env") {
  foreach ($line in Get-Content ".env") {
    if ($line -match '^\s*ONUM_HTTP_URL\s*=\s*(.+?)\s*$') { $onumUrl = $Matches[1] }
  }
}
if ([string]::IsNullOrWhiteSpace($onumUrl)) {
  Say "  ONUM_HTTP_URL is not set in .env." Red
  Say "  Create the Onum HTTP listener, then set e.g.:" Yellow
  Say "    ONUM_HTTP_URL=http://<addr>:<port>/<path>" Yellow
  Say "  See onum/HTTP-PUSH-SETUP.md. Aborting." Red
  exit 1
}
Say "  forwarding to: $onumUrl"
docker compose --profile httpfwd up -d kafka-http-forwarder | Out-Null
Say "  forwarder running" Green
Write-Host ""

# --- helpers -----------------------------------------------------------------
function Get-Lag {
  $sum = 0
  $out = docker exec kafka1 kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group $group 2>$null
  foreach ($l in $out) {
    if ($l -match "$group\s+\S+\s+\d+\s+\S+\s+\S+\s+(\d+)\s") { $sum += [int]$Matches[1] }
  }
  return $sum
}
# "delivered" is derived from lag (accurate, unlike the forwarder's milestone
# logs): everything produced this run that is no longer lagging has been POSTed
# to Onum (the forwarder commits its offset only after a successful 2xx).

# --- 5. Stream ---------------------------------------------------------------
Step "Streaming... (Ctrl+C to stop)"
Write-Host ""
$produced = 0
$sev = @("Low", "Medium", "High", "Critical")
$etypes = @("DetectionSummary", "ProcessRollup2", "NetworkConnect", "UserLogon", "DnsRequest")
try {
  while ($true) {
    if ($Count -gt 0 -and $produced -ge $Count) { break }
    $n = $BatchSize
    if ($Count -gt 0) { $n = [Math]::Min($BatchSize, $Count - $produced) }

    $lines = 1..$n | ForEach-Object {
      $produced++
      $ts = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
      $s = $sev[(Get-Random -Maximum $sev.Count)]
      $et = $etypes[(Get-Random -Maximum $etypes.Count)]
      "{""event"":{""marker"":""$marker"",""seq"":$produced,""timestamp"":$ts,""severity"":""$s"",""event_type"":""$et"",""host"":""WKS-$(Get-Random -Maximum 999)"",""user"":""user$(Get-Random -Maximum 99)""}}"
    }
    $lines -join "`n" | docker exec -i kafka1 kafka-console-producer --bootstrap-server localhost:9092 --topic $topic 2>$null

    $lag = Get-Lag
    $delivered = $produced - $lag
    if ($delivered -lt 0) { $delivered = 0 }
    $stamp = Get-Date -Format "HH:mm:ss"
    $lagTxt = if ($lag -eq 0) { "in-flight=0 (Onum caught up)" } else { "in-flight=$lag (draining)" }
    $lagColor = if ($lag -eq 0) { "Green" } else { "Yellow" }
    Write-Host ("[{0}] produced={1,-6} delivered->Onum={2,-6} {3}" -f $stamp, $produced, $delivered, $lagTxt) -ForegroundColor $lagColor

    if ($Count -gt 0 -and $produced -ge $Count) { break }
    Start-Sleep -Seconds $IntervalSeconds
  }
}
finally {
  Write-Host ""
  Step "Stopped. Letting the forwarder drain the last batch..."
  for ($i = 1; $i -le 6; $i++) {
    Start-Sleep -Seconds 3
    $lag = Get-Lag
    if ($lag -eq 0) { break }
    Say "  draining... lag=$lag"
  }
  $finalLag = Get-Lag
  $deliveredRun = $produced - $finalLag
  if ($deliveredRun -lt 0) { $deliveredRun = 0 }
  Write-Host ""
  Say  "  SUMMARY" White
  Say  "  produced this run : $produced"
  Say  "  delivered to Onum : $deliveredRun / $produced"
  Say  "  in-flight (lag)   : $finalLag"
  Say  "  marker            : $marker" Cyan
  Write-Host ""
  Say  "  Verify in Onum / NG-SIEM by searching:  $marker" Cyan
  Say  "  (Onum sparkline lags a few minutes - trust the search, not the chart.)" DarkGray
  Write-Host ""
}
