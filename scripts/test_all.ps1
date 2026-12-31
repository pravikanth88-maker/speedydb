# Full SpeedyDB test suite on native Windows (same steps as scripts/test_all.sh).
# Usage (from the repo root):  powershell -ExecutionPolicy Bypass -File scripts\test_all.ps1 [-CrashIters 20]
param([int]$CrashIters = $(if ($env:SPEEDYDB_CRASH_ITERS) { [int]$env:SPEEDYDB_CRASH_ITERS } else { 20 }))

# Native tools (cargo, python) write progress to stderr; Windows PowerShell 5.1 turns that into
# error records when output is redirected, so success is judged by exit codes, not by stderr.
$ErrorActionPreference = "Continue"
Set-Location (Join-Path $PSScriptRoot "..")

function Invoke-Step([string]$Name, [scriptblock]$Command) {
    Write-Host "== $Name ==" -ForegroundColor Cyan
    & $Command
    if ($LASTEXITCODE -ne 0) { throw "$Name failed (exit code $LASTEXITCODE)" }
}

Invoke-Step "cargo test" { cargo test --release }
Invoke-Step "cargo build --release" { cargo build --release }
Invoke-Step "pytest (core, shader sync, differential and SQL fuzz vs DuckDB)" { python -m pytest -q tests }
Invoke-Step "general tables (server killed during /t/<name>/ingest; folds and merges)" {
    python tests/gtable_crash_test.py --iters $CrashIters
}
Invoke-Step "default table of a .spdb (server killed during /ingest; acknowledged batches survive, SQL sees them)" {
    python tests/live_crash_test.py --iters 15
    if ($LASTEXITCODE -eq 0) { python tests/live_crash_test.py --iters 5 --scale 100 }
}
Write-Host "All tests passed." -ForegroundColor Green
