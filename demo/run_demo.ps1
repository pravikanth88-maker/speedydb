# Live dashboard launcher for native Windows (same as demo/run_demo.sh).
# Usage: powershell -ExecutionPolicy Bypass -File demo\run_demo.ps1 -File D:\speedydb\hits_M.spdb [-Port 8080] [-IngestRate 50000]
# Open http://127.0.0.1:<port>/ once the table has loaded and paste the reader token from <file>.tokens.
# With -IngestRate the server appends simulated rows while the page is open (in memory only).
param(
    [Parameter(Mandatory = $true)][string]$File,
    [int]$Port = 8080,
    [int]$IngestRate = 0
)

# Native tools (cargo, python) write progress to stderr; Windows PowerShell 5.1 turns that into
# error records when output is redirected, so success is judged by exit codes, not by stderr.
$ErrorActionPreference = "Continue"
$root = Join-Path $PSScriptRoot ".."
$bin = Join-Path $root "target\release\speedydb.exe"
if (-not (Test-Path $bin)) { throw "Build first: cargo build --release ($bin not found)" }

Write-Host "Open http://127.0.0.1:$Port/ once the table has loaded."
Write-Host "Reader token: the 'reader' line of $File.tokens (created on first run)."
$serveArgs = @("serve", $File, "--http", "127.0.0.1:$Port")
if ($IngestRate -gt 0) { $serveArgs += @("--simulate-ingest", "$IngestRate") }
& $bin @serveArgs
