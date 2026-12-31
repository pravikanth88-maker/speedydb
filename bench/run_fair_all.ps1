# Real-data dashboard benchmarks on native Windows (same as bench/run_fair_all.sh). Imports
# each dataset once (tools\import_dataset.py), then runs bench\fair_sql.py: the same SQL through
# SpeedyDB (the .spdb served as a general table) and DuckDB, answers checked. Raw files are read
# from data\raw\<key>\.
# Usage: powershell -ExecutionPolicy Bypass -File bench\run_fair_all.ps1 [-Machine home-pc] [-Datasets nyc_taxi,hits] [-DataDir D:\speedydb]
param(
    [string]$Machine = $env:COMPUTERNAME,
    [string[]]$Datasets = @("nyc_taxi", "ghcn", "bls", "hits"),
    [string]$DataDir = $(if ($env:DATA_DIR) { $env:DATA_DIR } else { "data" }),
    [int]$Runs = $(if ($env:RUNS) { [int]$env:RUNS } else { 9 }),
    [string]$OutDir = "bench_results\fair_sql"
)

# Native tools (cargo, python) write progress to stderr; Windows PowerShell 5.1 turns that into
# error records when output is redirected, so success is judged by exit codes, not by stderr.
$ErrorActionPreference = "Continue"
Set-Location (Join-Path $PSScriptRoot "..")
New-Item -ItemType Directory -Force $DataDir, $OutDir | Out-Null
cargo build --release
if ($LASTEXITCODE -ne 0) { throw "cargo build failed" }

foreach ($key in $Datasets) {
    $spdb = Join-Path $DataDir "${key}_M.spdb"
    $duck = Join-Path $DataDir "${key}_M.duckdb"
    if (-not (Test-Path $spdb) -or -not (Test-Path $duck)) {
        Write-Host "== import $key ==" -ForegroundColor Cyan
        python tools/import_dataset.py --dataset $key --src "data\raw\$key" --out $spdb --temp-dir $DataDir
        if ($LASTEXITCODE -ne 0) { throw "import $key failed" }
    }
}
python bench\fair_sql.py --bin target\release\speedydb.exe --data $DataDir --machine $Machine --datasets ($Datasets -join ",") --runs $Runs --out $OutDir
if ($LASTEXITCODE -ne 0) { throw "fair_sql: answers differ or a query failed" }
