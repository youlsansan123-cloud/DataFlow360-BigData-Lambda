<#
.SYNOPSIS
    Arrête proprement uniquement les stacks Docker de DataFlow 360 sous Windows.
.PARAMETER Volumes
    Supprime également les volumes Docker associés aux stacks du projet.
#>
param(
    [switch]$Volumes
)

$RootDir = Split-Path -Parent $PSScriptRoot
Set-Location $RootDir

$EnvFile = Join-Path $RootDir ".env"
$EnvArgs = @()
if (Test-Path $EnvFile) {
    $EnvArgs = @("--env-file", $EnvFile)
}

$DownArgs = @()
if ($Volumes) {
    $DownArgs = @("-v")
}

Write-Host "Arrêt des stacks Docker DataFlow 360..." -ForegroundColor Yellow

$stacks = @(
    "ingestion-streaming/docker-compose.yml",
    "analytics-engine/docker-compose.spark.yml",
    "infrastructure/docker-compose.yml",
    "etl-governance/docker-compose.yml"
)

foreach ($stack in $stacks) {
    Write-Host " -> $stack"
    docker compose @EnvArgs -f $stack down @DownArgs
}

Write-Host "Stacks DataFlow 360 arrêtées proprement." -ForegroundColor Green
