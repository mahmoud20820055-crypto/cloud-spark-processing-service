# Adds a teammate to the workspace. They get the project permissions through "account users".
# Usage: .\add_teammate.ps1 -Email someone@example.com
param([Parameter(Mandatory)] [string]$Email)
$cli = (Get-Command databricks -ErrorAction SilentlyContinue).Source
if (-not $cli) { $cli = Get-ChildItem "$env:LOCALAPPDATA\Microsoft\WinGet\Packages" -Recurse -Filter databricks.exe | Select-Object -First 1 -ExpandProperty FullName }
& $cli users create --user-name $Email
