# Adds a teammate to the workspace. They get the project data permissions through "account users".
# Usage: .\add_teammate.ps1 -Email someone@example.com
param([Parameter(Mandatory)] [string]$Email)
$cli = (Get-Command databricks -ErrorAction SilentlyContinue).Source
if (-not $cli) { $cli = Get-ChildItem "$env:LOCALAPPDATA\Microsoft\WinGet\Packages" -Recurse -Filter databricks.exe | Select-Object -First 1 -ExpandProperty FullName }

# Users created through the API get no entitlements, so they would see "Unable to view page".
$user = & $cli users create --user-name $Email --output json | ConvertFrom-Json
$patch = '{"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],"Operations":[{"op":"add","path":"entitlements","value":[{"value":"workspace-access"},{"value":"databricks-sql-access"}]}]}'
$tmp = Join-Path $env:TEMP "dbx_entitlements.json"
Set-Content $tmp $patch -Encoding ascii
& $cli users patch $user.id --json "@$tmp"
Write-Host "added $Email with workspace access"
