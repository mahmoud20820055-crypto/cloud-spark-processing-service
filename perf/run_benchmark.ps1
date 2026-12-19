param(
    [string]$Source = "/Volumes/workspace/spark_project/results/prepared_data",
    [double]$Fraction = 1.0,
    [string]$Label = "test",
    [int]$Scale = 1
)
$ErrorActionPreference = "Continue"
$here = $PSScriptRoot
$cli = (Get-Command databricks -ErrorAction SilentlyContinue).Source
if (-not $cli) { $cli = Get-ChildItem "$env:LOCALAPPDATA\Microsoft\WinGet\Packages" -Recurse -Filter databricks.exe | Select-Object -First 1 -ExpandProperty FullName }

$user = (& $cli current-user me --output json | ConvertFrom-Json).userName
$remoteDir = "/Workspace/Users/$user/spark_project/perf"
$volumeDir = "/Volumes/workspace/spark_project/results/perf"
& $cli workspace mkdirs $remoteDir
& $cli workspace import "$remoteDir/benchmark_job.py" --file "$here\benchmark_job.py" --format AUTO --overwrite
& $cli workspace import "$remoteDir/analyze.py" --file "$here\analyze.py" --format AUTO --overwrite
& $cli fs mkdir "dbfs:$volumeDir"

$benchParams = @("--source", $Source, "--fraction", "$Fraction", "--label", $Label, "--scale", "$Scale") | ConvertTo-Json -Compress
$analyzeParams = @("$volumeDir/timings.csv", "--label", $Label) | ConvertTo-Json -Compress
$job = @"
{"run_name":"perf-$Label","tasks":[
 {"task_key":"benchmark","spark_python_task":{"python_file":"$remoteDir/benchmark_job.py","parameters":$benchParams},"environment_key":"default"},
 {"task_key":"analyze","depends_on":[{"task_key":"benchmark"}],"spark_python_task":{"python_file":"$remoteDir/analyze.py","parameters":$analyzeParams},"environment_key":"default"}
],"environments":[{"environment_key":"default","spec":{"client":"4","dependencies":["matplotlib","pandas"]}}]}
"@
$jobFile = Join-Path $env:TEMP "perf_submit.json"
Set-Content $jobFile $job -Encoding ascii
Write-Host "Running benchmark on Databricks (this takes a while)..."
& $cli jobs submit --json "@$jobFile" --timeout 180m | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Benchmark job failed; open Jobs & Pipelines > Runs in Databricks for details." }

foreach ($file in "timings.csv", "summary.csv", "performance.png") {
    & $cli fs cp "dbfs:$volumeDir/$file" "$here\$file" --overwrite
}
Get-Content "$here\summary.csv"




