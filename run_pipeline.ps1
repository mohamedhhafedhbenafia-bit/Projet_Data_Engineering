$ErrorActionPreference = "Stop"

$projectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$configPath = Join-Path $projectRoot "config\project_config.yaml"

python -m src.jobs.feeder --config $configPath
if ($LASTEXITCODE -ne 0) { throw "feeder failed" }
python -m src.jobs.processor --config $configPath
if ($LASTEXITCODE -ne 0) { throw "processor failed" }
python -m src.jobs.datamart --config $configPath
if ($LASTEXITCODE -ne 0) { throw "datamart failed" }

Write-Host "Pipeline completed successfully."
