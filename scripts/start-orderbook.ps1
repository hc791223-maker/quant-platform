# Start the G08 order book engine in background (separate process; does not block the main collector)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (Test-Path 'D:\Tools\node-v24.24.0') { $env:PATH = 'D:\Tools\node-v24.24.0;' + $env:PATH }
$eng = Join-Path $root 'market-engine'
$pidFile = Join-Path $root 'runtime\orderbook.pid'
$logDir = Join-Path $root 'logs'
New-Item -ItemType Directory -Force -Path (Join-Path $root 'runtime'), $logDir | Out-Null
if (-not (Test-Path (Join-Path $eng 'dist\orderbook.js'))) { & (Join-Path $PSScriptRoot 'install.ps1') }
if (Test-Path $pidFile) {
  $old = [int](Get-Content $pidFile -Raw)
  if (Get-Process -Id $old -ErrorAction SilentlyContinue) { Write-Host "orderbook already running pid=$old"; exit 0 }
}
$cfg = Get-Content (Join-Path $root 'config\exchanges.json') -Raw -Encoding utf8 | ConvertFrom-Json
if ($cfg.proxy) { $env:HTTPS_PROXY = $cfg.proxy; $env:HTTP_PROXY = $cfg.proxy }
if (-not $env:HTTPS_PROXY) {
  $reg = Get-ItemProperty 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Internet Settings' -ErrorAction SilentlyContinue
  if ($reg.ProxyEnable -eq 1 -and $reg.ProxyServer) {
    $p = $reg.ProxyServer; if ($p -notmatch '^https?://') { $p = 'http://' + $p }
    $env:HTTPS_PROXY = $p; $env:HTTP_PROXY = $p
  }
}
Remove-Item (Join-Path $root 'runtime\stop-ob.request') -ErrorAction SilentlyContinue
# keep previous run's 30s status log for audit; new process starts a fresh orderbook-status.jsonl
$statusLog = Join-Path $logDir 'orderbook-status.jsonl'
if (Test-Path $statusLog) {
  $archiveDir = Join-Path $logDir 'archive'
  New-Item -ItemType Directory -Force -Path $archiveDir | Out-Null
  Move-Item -Path $statusLog -Destination (Join-Path $archiveDir ("orderbook-status-{0}.jsonl" -f (Get-Date).ToString('yyyyMMdd-HHmmss'))) -Force
}
$node = (Get-Command node).Source
$p = Start-Process -FilePath $node -ArgumentList 'dist/orderbook.js' -WorkingDirectory $eng -WindowStyle Hidden -PassThru `
  -RedirectStandardOutput (Join-Path $logDir 'orderbook.out.log') -RedirectStandardError (Join-Path $logDir 'orderbook.err.log')
Set-Content -Path $pidFile -Value $p.Id -Encoding ascii
Write-Host "orderbook started pid=$($p.Id) logs=$logDir"