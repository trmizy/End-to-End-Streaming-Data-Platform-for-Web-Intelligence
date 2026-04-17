param(
    [string]$VmHost = "10.0.2.15",
    [int]$VmPort = 2222,
    [string]$VmUser = "hadoop",
    [string]$LocalMapReduceDir = "d:/HK2_2025_2026/big data/cuoiky/hadoop/python_mapreduce",
    [string]$LocalInputCsv = "d:/HK2_2025_2026/big data/cuoiky/BIG-DATA/binance_data/klines_1m.csv",
    [string]$RemoteHome = "/home/hadoop",
    [string]$PgHost = "localhost",
    [string]$PgPort = "5432",
    [string]$PgDatabase = "binance",
    [string]$PgUser = "binance",
    [string]$PgPassword = "binance"
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path $LocalMapReduceDir)) {
    throw "Local mapreduce dir not found: $LocalMapReduceDir"
}
if (-not (Test-Path $LocalInputCsv)) {
    throw "Local input csv not found: $LocalInputCsv"
}

Write-Host "[1/4] Upload python_mapreduce folder to VM"
scp -P $VmPort -r "$LocalMapReduceDir" "${VmUser}@${VmHost}:${RemoteHome}/"

Write-Host "[2/4] Upload CSV input to VM home"
scp -P $VmPort "$LocalInputCsv" "${VmUser}@${VmHost}:${RemoteHome}/klines_1m.csv"

$remoteCmd = @"
set -e
cd ${RemoteHome}/python_mapreduce
chmod +x *.py *.sh
bash run_pipeline_python_streaming.sh ${RemoteHome}/klines_1m.csv
PGHOST=${PgHost} PGPORT=${PgPort} PGDATABASE=${PgDatabase} PGUSER=${PgUser} PGPASSWORD=${PgPassword} bash export_and_load_postgres.sh
"@

Write-Host "[3/4] Run Hadoop Streaming pipeline on VM"
ssh -p $VmPort "${VmUser}@${VmHost}" $remoteCmd

$checkCmd = @"
set -e
psql -h ${PgHost} -p ${PgPort} -U ${PgUser} -d ${PgDatabase} -c \"SELECT COUNT(*) AS agg_rows FROM mr_daily_agg;\"
psql -h ${PgHost} -p ${PgPort} -U ${PgUser} -d ${PgDatabase} -c \"SELECT COUNT(*) AS topn_rows FROM mr_topn_volume;\"
"@

Write-Host "[4/4] Validate loaded rows in PostgreSQL"
ssh -p $VmPort "${VmUser}@${VmHost}" "PGPASSWORD=${PgPassword} $checkCmd"

Write-Host "Completed: code deployed, mapreduce executed, data saved to PostgreSQL."
