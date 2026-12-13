# Recreates the project's Databricks infrastructure: schema, storage volumes, permissions, app.
# Needs the Databricks CLI logged in:  databricks auth login --host <workspace-url>
$ErrorActionPreference = "Continue"
$cli = (Get-Command databricks -ErrorAction SilentlyContinue).Source
if (-not $cli) { $cli = Get-ChildItem "$env:LOCALAPPDATA\Microsoft\WinGet\Packages" -Recurse -Filter databricks.exe | Select-Object -First 1 -ExpandProperty FullName }

$catalog = "workspace"
$schema = "spark_project"
$appName = "spark-service"
$tmp = Join-Path $env:TEMP "dbx_grants.json"

function Grant-Privileges($securable, $name, $principal, [string[]]$privileges) {
    $body = @{ changes = @(@{ principal = $principal; add = $privileges }) } | ConvertTo-Json -Depth 4 -Compress
    Set-Content $tmp $body -Encoding ascii
    & $cli grants update $securable $name --json "@$tmp" | Out-Null
    Write-Host "granted $($privileges -join ',') on $name to $principal"
}

# 1. Storage: one schema, three managed volumes (backed by the workspace's S3 storage)
& $cli schemas create $schema $catalog --comment "Cloud Spark course project" | Out-Null
foreach ($volume in "uploads", "results", "scripts") {
    & $cli volumes create $catalog $schema $volume MANAGED --comment "$volume storage" | Out-Null
    Write-Host "volume /Volumes/$catalog/$schema/$volume ready"
}

# 2. Permissions: every user added to the workspace (the team) can read and write project data
Grant-Privileges catalog $catalog "account users" @("USE_CATALOG")
Grant-Privileges schema "$catalog.$schema" "account users" @("USE_SCHEMA", "READ_VOLUME", "WRITE_VOLUME", "SELECT", "MODIFY", "CREATE_TABLE")

# 3. Deployment: Databricks App, with its own service principal limited to this schema
& $cli apps create $appName --description "Cloud Spark processing service" --timeout 20m | Out-Null
$app = & $cli apps get $appName --output json | ConvertFrom-Json
Grant-Privileges catalog $catalog $app.service_principal_client_id @("USE_CATALOG")
Grant-Privileges schema "$catalog.$schema" $app.service_principal_client_id @("USE_SCHEMA", "READ_VOLUME", "WRITE_VOLUME", "SELECT", "MODIFY")
& "$PSScriptRoot\deploy_app.ps1"
