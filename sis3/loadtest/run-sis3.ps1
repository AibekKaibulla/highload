# SIS #3 Reproducible Staged Benchmark Runner (PowerShell)
# Runs Stages 0..4 (one variable at a time) on 50k polls / 100k options / 500k votes.
param(
    [string]$Dur = "20s",
    [int]$Rate = 500
)

$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
New-Item -ItemType Directory -Force -Path "results" | Out-Null

function Run-PsqlPrimary([string]$Sql) {
    $Sql | docker compose exec -T postgres-primary psql -U polls -d polls -v ON_ERROR_STOP=1
}

function Run-PsqlReplica([string]$Sql) {
    $Sql | docker compose exec -T postgres-replica psql -U polls -d polls -v ON_ERROR_STOP=1
}

function Run-Bench([string]$Name, [string]$Op, [int]$R) {
    k6 run -q -e NAME=$Name -e OP=$Op -e RATE=$R -e DURATION=$Dur loadtest/bench-db.js
}

Write-Host "== Starting SIS #3 stack =="
docker compose up --build -d
Start-Sleep -Seconds 10

Write-Host "== Seeding 50k polls, 100k options, 500k votes =="
Get-Content loadtest/seed.sql -Raw | docker compose exec -T postgres-primary psql -U polls -d polls

Write-Host "== Warm-up =="
Run-Bench "warmup-mixed" "mixed" 300 | Out-Null

Write-Host "== Capturing EXPLAIN (ANALYZE, BUFFERS) on tuned schema =="
Get-Content loadtest/explain.sql -Raw | docker compose exec -T postgres-primary psql -U polls -d polls > results/explain-tuned.txt

Write-Host "== Running k6 benchmarks (Stage: Tuned + Partitioned + Replica + PgBouncer) =="
$rows = @()
$rows += Run-Bench "tuned-vote-500" "vote" 500
$rows += Run-Bench "tuned-results-miss-500" "results_miss" 500
$rows += Run-Bench "tuned-list-creator-500" "list_creator" 500
$rows += Run-Bench "tuned-mixed-$Rate" "mixed" $Rate
$rows | Set-Content results/summary-tuned.md
Write-Host "Done -> results/summary-tuned.md"
