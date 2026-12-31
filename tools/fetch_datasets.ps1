# Public dataset downloader for Windows (same as tools/fetch_datasets.sh).
# Downloads into data\raw\<key>\, skips existing files, writes SHA256SUMS.
# Usage: powershell -ExecutionPolicy Bypass -File tools\fetch_datasets.ps1 -Key hits
#        powershell -ExecutionPolicy Bypass -File tools\fetch_datasets.ps1 -Key nyc_taxi -Years 2023
# BLS blocks requests without a contact email: set $env:BLS_USER_AGENT = "YourApp/1.0 (you@example.com)".
param(
    [Parameter(Mandatory = $true)][ValidateSet("nyc_taxi", "ghcn", "hits", "bls")][string]$Key,
    [string[]]$Years = @("2023")
)

# Native tools (cargo, python) write progress to stderr; Windows PowerShell 5.1 turns that into
# error records when output is redirected, so success is judged by exit codes, not by stderr.
$ErrorActionPreference = "Continue"
Set-Location (Join-Path $PSScriptRoot "..")
$raw = "data\raw\$Key"
New-Item -ItemType Directory -Force $raw | Out-Null

function Get-File([string]$Url, [string]$Out, [string]$UserAgent = "SpeedyDB-Benchmark/0.5") {
    if (Test-Path $Out) { Write-Host "skip (exists): $Out"; return }
    Write-Host "fetch: $Url -> $Out"
    # curl.exe ships with Windows 10+; it resumes nothing but retries and streams to disk.
    & curl.exe -fL --retry 3 -A $UserAgent -o "$Out.tmp" $Url
    if ($LASTEXITCODE -ne 0) { Remove-Item -ErrorAction SilentlyContinue "$Out.tmp"; throw "download failed: $Url" }
    Move-Item -Force "$Out.tmp" $Out
}

switch ($Key) {
    "nyc_taxi" {
        foreach ($y in $Years) {
            foreach ($m in 1..12) {
                $mm = "{0:D2}" -f $m
                Get-File "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_$y-$mm.parquet" "$raw\yellow_tripdata_$y-$mm.parquet"
            }
        }
    }
    "ghcn" {
        foreach ($y in $Years) { Get-File "https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/$y.csv.gz" "$raw\$y.csv.gz" }
    }
    "hits" { Get-File "https://datasets.clickhouse.com/hits_compatible/hits.parquet" "$raw\hits.parquet" }
    "bls" {
        if (-not $env:BLS_USER_AGENT) { throw "set `$env:BLS_USER_AGENT = 'YourApp/1.0 (you@example.com)' before downloading BLS data" }
        Get-File "https://download.bls.gov/pub/time.series/ce/ce.data.0.AllCESSeries" "$raw\ce.data.0.AllCESSeries.txt" $env:BLS_USER_AGENT
    }
}

Get-ChildItem $raw -File | Where-Object { $_.Name -ne "SHA256SUMS" -and $_.Extension -ne ".tmp" } | ForEach-Object {
    "{0}  {1}" -f (Get-FileHash $_.FullName -Algorithm SHA256).Hash.ToLower(), $_.Name
} | Set-Content -Encoding ascii "$raw\SHA256SUMS"
Write-Host "Updated $raw\SHA256SUMS"
