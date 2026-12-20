# Install dependencies + build the market engine (D:\QuantPlatform\market-engine)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
if (Test-Path 'D:\Tools\node-v24.24.0') { $env:PATH = 'D:\Tools\node-v24.24.0;' + $env:PATH }
$cfg = Get-Content (Join-Path $root 'config\exchanges.json') -Raw -Encoding utf8 | ConvertFrom-Json
if ($cfg.proxy) { $env:HTTPS_PROXY = $cfg.proxy; $env:HTTP_PROXY = $cfg.proxy }
if (-not $env:HTTPS_PROXY) {
  $reg = Get-ItemProperty 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Internet Settings' -ErrorAction SilentlyContinue
  if ($reg.ProxyEnable -eq 1 -and $reg.ProxyServer) {
    $p = $reg.ProxyServer; if ($p -notmatch '^https?://') { $p = 'http://' + $p }
    $env:HTTPS_PROXY = $p; $env:HTTP_PROXY = $p
  }
}
Set-Location (Join-Path $root 'market-engine')
npm install --no-audit --no-fund
if ($LASTEXITCODE -ne 0) { throw "npm install failed ($LASTEXITCODE)" }
& .\node_modules\.bin\tsc.cmd --noEmit
if ($LASTEXITCODE -ne 0) { throw "typecheck failed ($LASTEXITCODE)" }
& .\node_modules\.bin\tsc.cmd
if ($LASTEXITCODE -ne 0) { throw "build failed ($LASTEXITCODE)" }
Write-Host "install+build OK: $(Join-Path $root 'market-engine\dist\index.js')"