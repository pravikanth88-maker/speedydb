# One-command hardware benchmark for a new Intel/AMD laptop (AVX-512, P/E cores, NUMA).
# Run from the SpeedyDB repo root on the laptop after building release speedydb.exe:
#   powershell -ExecutionPolicy Bypass -File scripts/v2/hw_laptop_check.ps1
param(
    [string]$Bin = "target\release\speedydb.exe",
    [string]$ProbePath = (Get-Location).Path
)

$ErrorActionPreference = "Stop"
if (-not (Test-Path $Bin)) {
    throw "Binary not found: $Bin (build with: cargo build --release)"
}

Write-Host "=== SpeedyDB Hardware Probe & SIMD Microbenchmark ===" -ForegroundColor Cyan
& $Bin hw $ProbePath --bench

Write-Host "`n=== Machine-readable JSON (default) ===" -ForegroundColor Cyan
& $Bin hw $ProbePath --json

Write-Host "`n=== P-core pinning test (SPEEDYDB_PIN_PCORES=on vs off) ===" -ForegroundColor Cyan
$env:SPEEDYDB_PIN_PCORES = "on"
& $Bin hw $ProbePath --bench | Select-String "scalar:|avx2:|avx512:|Cores:"
$env:SPEEDYDB_PIN_PCORES = "off"
& $Bin hw $ProbePath --bench | Select-String "scalar:|avx2:|avx512:|Cores:"
Remove-Item Env:SPEEDYDB_PIN_PCORES -ErrorAction SilentlyContinue
