param(
    [ValidateSet("1", "2", "3", "all")]
    [string]$Partie = "all"
)

$ErrorActionPreference = "Stop"
$projectRoot = Split-Path -Parent $PSScriptRoot

function Invoke-Compose {
    param([string[]]$Arguments)

    & docker compose @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Échec de docker compose $($Arguments -join ' ')."
    }
}

function Invoke-Partie {
    param([string]$ScriptName)

    Write-Host "`n========== $ScriptName ==========" -ForegroundColor Cyan
    Invoke-Compose @(
        "exec", "-e", "SAHLPAY_KEEP_SPARK_UI=1",
        "jupyter", "python3", "/workspace/$ScriptName"
    )
}

Push-Location $projectRoot
try {
    try {
        $null = Invoke-WebRequest `
            -Uri "http://localhost:9000/minio/health/live" `
            -UseBasicParsing `
            -TimeoutSec 3
    }
    catch {
        throw "MinIO doit être démarré sur Windows (API http://localhost:9000) avant ce script."
    }

    Write-Host "Démarrage des services SahlPay..."
    Invoke-Compose @("up", "-d", "--build")

    $jupyterReady = $false
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        & docker compose exec -T jupyter python3 -c "import pyspark" *> $null
        if ($LASTEXITCODE -eq 0) {
            $jupyterReady = $true
            break
        }
        Start-Sleep -Seconds 2
    }
    if (-not $jupyterReady) {
        throw "Le conteneur Jupyter n'est pas prêt après 60 secondes."
    }

    if ($Partie -eq "2" -or $Partie -eq "3" -or $Partie -eq "all") {
        Write-Host "`n========== Génération de l'historique (50 000 événements) ==========" -ForegroundColor Cyan
        Invoke-Compose @(
            "exec", "-T", "jupyter", "python3", "/producer/producer.py",
            "--mode", "file", "--n", "50000",
            "--merchants", "/data/history/merchants.json",
            "--output", "/data/history/transactions_history.jsonl"
        )
    }

    if ($Partie -eq "1" -or $Partie -eq "all") {
        Invoke-Partie "partie1_cluster.py"
    }
    if ($Partie -eq "2" -or $Partie -eq "all") {
        Invoke-Partie "partie2_rdd.py"
    }
    if ($Partie -eq "3" -or $Partie -eq "all") {
        Invoke-Partie "partie3_dataframes.py"
    }

    Write-Host "`nDémonstration terminée. Les données générées sont conservées dans data/ et MinIO."
}
finally {
    Pop-Location
}
