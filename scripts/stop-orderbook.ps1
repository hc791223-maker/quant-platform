# Graceful stop for the G08 order book engine (runtime/stop-ob.request)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$pidFile = Join-Path $root 'runtime\orderbook.pid'
if (-not (Test-Path $pidFile)) { Write-Host 'orderbook not running (no pid file)'; exit 0 }
$obPid = [int](Get-Content $pidFile -Raw)
if (-not (Get-Process -Id $obPid -ErrorAction SilentlyContinue)) { Remove-Item $pidFile -Force -ErrorAction SilentlyContinue; Write-Host "orderbook not running (stale pid $obPid)"; exit 0 }
Set-Content -Path (Join-Path $root 'runtime\stop-ob.request') -Value '1' -Encoding ascii
for ($i = 0; $i -lt 40; $i++) {
  Start-Sleep -Milliseconds 500
  if (-not (Get-Process -Id $obPid -ErrorAction SilentlyContinue)) { break }
}
if (Get-Process -Id $obPid -ErrorAction SilentlyContinue) { Stop-Process -Id $obPid -Force; Write-Host "force-killed orderbook pid=$obPid" }
else { Write-Host "orderbook stopped gracefully pid=$obPid" }
Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
Remove-Item (Join-Path $root 'runtime\stop-ob.request') -Force -ErrorAction SilentlyContinue