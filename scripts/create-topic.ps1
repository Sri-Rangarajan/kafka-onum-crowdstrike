# Creates the pipeline topic on the running 3-node cluster.
# Usage:  ./scripts/create-topic.ps1

$ErrorActionPreference = "Stop"

$topic       = if ($env:TOPIC_NAME)        { $env:TOPIC_NAME }        else { "crowdstrike-events" }
$partitions  = if ($env:TOPIC_PARTITIONS)  { $env:TOPIC_PARTITIONS }  else { "3" }
$replication = if ($env:TOPIC_REPLICATION) { $env:TOPIC_REPLICATION } else { "3" }

Write-Host "Creating topic '$topic' (partitions=$partitions, replication=$replication)..."

docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 `
  --create --if-not-exists `
  --topic $topic `
  --partitions $partitions `
  --replication-factor $replication

Write-Host "`nCurrent topics:"
docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 --list

Write-Host "`nDescribe '$topic':"
docker exec kafka1 kafka-topics --bootstrap-server localhost:9092 --describe --topic $topic
