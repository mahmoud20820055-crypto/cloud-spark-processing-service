# Uploads the app/ folder to the workspace and deploys it to the Databricks App.
$ErrorActionPreference = "Continue"
$cli = (Get-Command databricks -ErrorAction SilentlyContinue).Source
if (-not $cli) { $cli = Get-ChildItem "$env:LOCALAPPDATA\Microsoft\WinGet\Packages" -Recurse -Filter databricks.exe | Select-Object -First 1 -ExpandProperty FullName }

$appName = "spark-service"
# Shared project folder (owned by Person 1, shared with the team), so every teammate deploys the same source.
$remote = "/Workspace/Users/mahmoud20820055@gmail.com/spark_project/app"
$local = Join-Path (Split-Path $PSScriptRoot -Parent) "app"

# Free Edition stops app compute after a while; deploying needs it running.
$state = (& $cli apps get $appName --output json | ConvertFrom-Json).compute_status.state
if ($state -ne "ACTIVE") {
    Write-Host "app compute is $state, starting it (takes a few minutes)..."
    & $cli apps start $appName --timeout 20m | Out-Null
}

& $cli workspace import-dir $local $remote --overwrite
$result = & $cli apps deploy $appName --source-code-path $remote --timeout 20m --output json | ConvertFrom-Json
$app = & $cli apps get $appName --output json | ConvertFrom-Json
Write-Host "deployment: $($result.status.state) - $($result.status.message)"
Write-Host "url: $($app.url)"
