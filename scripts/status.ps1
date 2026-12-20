# Show collector runtime + latest snapshot stats
if (Test-Path 'D:\Tools\node-v24.24.0') { $env:PATH = 'D:\Tools\node-v24.24.0;' + $env:PATH }
$root = Split-Path -Parent $PSScriptRoot
node (Join-Path $root 'tools\status.mjs')