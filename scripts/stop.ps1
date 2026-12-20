# Graceful stop: writes runtime/stop.request so the engine flushes gzip/jsonl + final snapshot, then exits.
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$pidFile = Join-Path $root 'runtime\engine.pid'
if (-not (Test-Path $pidFile)) { Write-Host 'not running (no pid file)'; exit 0 }
$enginePid = [int](Get-Content $pidFile -Raw)
$proc = Get-Process -Id $enginePid -ErrorAction SilentlyContinue
if (-not $proc) { Remove-Item $pidFile -Force -ErrorAction SilentlyContinue; Write-Host "not running (stale pid $enginePid)"; exit 0 }
Set-Content -Path (Join-Path $root 'runtime\stop.request') -Value '1' -Encoding ascii
for ($i = 0; $i -lt 40; $i++) {
  Start-Sleep -Milliseconds 500
  if (-not (Get-Process -Id $enginePid -ErrorAction SilentlyContinue)) { break }
}
if (Get-Process -Id $enginePid -ErrorAction SilentlyContinue) { Stop-Process -Id $enginePid -Force; Write-Host "force-killed pid=$enginePid (graceful timeout)" }
else { Write-Host "stopped gracefully pid=$enginePid" }
Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
Remove-Item (Join-Path $root 'runtime\stop.request') -Force -ErrorAction SilentlyContinue