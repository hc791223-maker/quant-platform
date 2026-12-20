# Start the market engine in background (hidden window), write runtime/engine.pid + logs/engine.*.log
# Proxy priority: config/exchanges.json proxy > env HTTPS_PROXY > Windows system proxy > direct
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (Test-Path 'D:\Tools\node-v24.24.0') { $env:PATH = 'D:\Tools\node-v24.24.0;' + $env:PATH }
$eng = Join-Path $root 'market-engine'
$pidFile = Join-Path $root 'runtime\engine.pid'
$logDir = Join-Path $root 'logs'
New-Item -ItemType Directory -Force -Path (Join-Path $root 'runtime'), $logDir | Out-Null
if (-not (Test-Path (Join-Path $eng 'dist\index.js'))) { & (Join-Path $PSScriptRoot 'install.ps1') }
if (Test-Path $pidFile) {
  $old = [int](Get-Content $pidFile -Raw)
  if (Get-Process -Id $old -ErrorAction SilentlyContinue) { Write-Host "already running pid=$old"; exit 0 }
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
Remove-Item (Join-Path $root 'runtime\stop.request') -ErrorAction SilentlyContinue
$node = (Get-Command node).Source
$p = Start-Process -FilePath $node -ArgumentList 'dist/index.js' -WorkingDirectory $eng -WindowStyle Hidden -PassThru `
  -RedirectStandardOutput (Join-Path $logDir 'engine.out.log') -RedirectStandardError (Join-Path $logDir 'engine.err.log')
Set-Content -Path $pidFile -Value $p.Id -Encoding ascii
Write-Host "started pid=$($p.Id) proxy=$(if ($env:HTTPS_PROXY) { $env:HTTPS_PROXY } else { 'direct' }) logs=$logDir"