# Run from the checked-out, published revision on an empty Always Free team.
[CmdletBinding()]
param(
  [Parameter(Mandatory)] [string]$Team,
  [Parameter(Mandatory)] [string]$Location,
  [switch]$Create
)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
Set-Location ..
$cli = Join-Path (Get-Location) 'output/tools/altr-0.8.1.exe'
if (!(Test-Path -LiteralPath $cli)) { $cli = (Get-Command altr -CommandType Application).Source }
$rev = git rev-parse HEAD
if ($LASTEXITCODE -ne 0 -or $rev -notmatch '^[a-f0-9]{40}$') { throw 'Expected a Git checkout' }
if ((git status --porcelain -- scripts/server.sh scripts/server-deps.sh scripts/server.py dags retail)) {
  throw 'Publish the server files before deploying'
}
$repo = 'Jai-Prashanna-Rao/PaperLane-kafka-airflow'
$archive = "https://codeload.github.com/$repo/tar.gz/$rev"
$path = "/opt/airflow/release-$rev"
$start = "bash -c 'set -eo pipefail; mkdir -p $path; if [ ! -f $path/.ready ]; then curl -fsSL --retry 3 $archive | tar -xz --strip-components=1 -C $path; touch $path/.ready; fi; exec bash $path/scripts/server.sh'"
$image = 'apache/airflow@sha256:5dd3b2282d1e1b708af1ecbdb67c33088a5e8df2da3a47bd44f0d06cc186f407'
if (!$Create) {
  Write-Output "Image $image"
  Write-Output "Start command $start"
  Write-Output 'Port 8095, 3072 MB RAM, 120% CPU, 10240 MB disk, data folder /opt/airflow/paperlane'
  Write-Output 'Set CONNECTION_CHECK_MAX_COUNT=0 and PAPERLANE_HOME=/opt/airflow/paperlane'
  return
}
& $cli docker create paperlane-pipeline $image --team $Team --location $Location `
  --cpu 120 --memory 3072 --disk 10240 --port 8095 `
  --env CONNECTION_CHECK_MAX_COUNT=0 --env PAPERLANE_HOME=/opt/airflow/paperlane `
  --command $start
if ($LASTEXITCODE) {throw 'Altare deployment failed. Inspect the team and existing apps before retrying.'}
