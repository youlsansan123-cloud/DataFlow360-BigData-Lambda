<#
.SYNOPSIS
    Déploie la plateforme DataFlow 360 sous Windows (PowerShell).
.PARAMETER WithEtl
    Démarre également la stack ETL & Serving (Jupyter, PostgreSQL, Adminer).
.PARAMETER SkipDashboard
    Démarre uniquement les conteneurs Docker sans lancer Streamlit.
#>
param(
    [switch]$WithEtl,
    [switch]$SkipDashboard
)

$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot
Set-Location $RootDir

$EnvFile = Join-Path $RootDir ".env"
$EnvArgs = @()
$DockerNetwork = "hadoop"
$StreamlitPort = "8501"

if (Test-Path $EnvFile) {
    $EnvArgs = @("--env-file", $EnvFile)
    Get-Content $EnvFile | ForEach-Object {
        if ($_ -match '^\s*([^#][^=]+?)\s*=\s*(.*)\s*$') {
            $key = $matches[1].Trim()
            $val = $matches[2].Trim()
            [Environment]::SetEnvironmentVariable($key, $val, "Process")
            if ($key -eq "DOCKER_NETWORK") { $DockerNetwork = $val }
            if ($key -eq "STREAMLIT_PORT") { $StreamlitPort = $val }
        }
    }
}

$DataDir = Join-Path $RootDir "data"
if (-not (Test-Path $DataDir)) {
    New-Item -ItemType Directory -Path $DataDir | Out-Null
}

Write-Host "[1/5] Initialisation du réseau Docker ($DockerNetwork)..." -ForegroundColor Cyan
$existingNet = docker network ls --filter "name=^${DockerNetwork}$" --format "{{.Name}}"
if (-not $existingNet) {
    docker network create $DockerNetwork | Out-Null
}

Write-Host "[2/5] Déploiement du Data Lake distribué (HDFS & YARN)..." -ForegroundColor Cyan
docker compose @EnvArgs -f infrastructure/docker-compose.yml up -d

Write-Host "[3/5] Déploiement du moteur de calcul distribué (Apache Spark)..." -ForegroundColor Cyan
docker compose @EnvArgs -f analytics-engine/docker-compose.spark.yml up -d

Write-Host "[4/5] Déploiement du bus événementiel temps réel (Apache Kafka)..." -ForegroundColor Cyan
docker compose @EnvArgs -f ingestion-streaming/docker-compose.yml up -d

if ($WithEtl) {
    Write-Host "[4b] Déploiement de la stack ETL & Serving (Jupyter / PostgreSQL / Adminer)..." -ForegroundColor Cyan
    docker compose @EnvArgs -f etl-governance/docker-compose.yml up -d
}

if (-not $SkipDashboard) {
    Write-Host "[5/5] Démarrage du portail DataFlow 360 (http://localhost:$StreamlitPort)..." -ForegroundColor Green
    python -m streamlit run observability-bi/app.py --server.port $StreamlitPort
} else {
    Write-Host "Conteneurs démarrés. Lancez Streamlit avec : python -m streamlit run observability-bi/app.py --server.port $StreamlitPort" -ForegroundColor Green
}
