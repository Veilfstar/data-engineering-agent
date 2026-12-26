[CmdletBinding()]
param(
    [switch]$CheckOnly,
    [switch]$StartMetadata,
    [ValidateRange(5, 300)][int]$TimeoutSeconds = 90
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path $PSScriptRoot -Parent
$launcher = Join-Path $PSScriptRoot 'Start-WorkspaceUI.ps1'
$services = @(
    @{ Name = 'data'; Port = 8011; Path = '/health' }
    @{ Name = 'api'; Port = 8787; Path = '/healthz' }
    @{ Name = 'web'; Port = 8010; Path = '/' }
)

function Test-WorkbenchService($Service) {
    try {
        $result = Invoke-WebRequest -Uri "http://127.0.0.1:$($Service.Port)$($Service.Path)" `
            -UseBasicParsing -TimeoutSec 3
        return $result.StatusCode -eq 200
    } catch {
        return $false
    }
}

if ($CheckOnly) {
    $unavailable = @()
    foreach ($service in $services) {
        $ready = Test-WorkbenchService $service
        [pscustomobject]@{ Service = $service.Name; Port = $service.Port; Ready = $ready }
        if (-not $ready) { $unavailable += $service.Name }
    }
    if ($unavailable.Count) { exit 1 }
    return
}

if ($StartMetadata) {
    & docker info --format '{{.ServerVersion}}' 2>$null | Out-Null
    if ($LASTEXITCODE -ne 0) {
        & docker desktop start --timeout $TimeoutSeconds
        if ($LASTEXITCODE -ne 0) { throw 'Docker Desktop did not start.' }
    }
    $composeFile = Join-Path $projectRoot 'deploy/compose.yaml'
    $environmentFile = Join-Path $projectRoot '.env'
    & docker compose --env-file $environmentFile -f $composeFile --profile metadata up -d --wait `
        --wait-timeout $TimeoutSeconds postgres
    if ($LASTEXITCODE -ne 0) { throw 'PostgreSQL did not become ready.' }
}

$logDirectory = Join-Path $projectRoot 'workspaces/workbench-launch'
New-Item -ItemType Directory -Path $logDirectory -Force | Out-Null
$shellPath = (Get-Process -Id $PID).Path
foreach ($service in $services) {
    if (Test-WorkbenchService $service) { continue }
    if (Get-NetTCPConnection -LocalPort $service.Port -State Listen -ErrorAction SilentlyContinue) {
        throw "Port $($service.Port) is already listening but $($service.Name) did not pass its readiness check."
    }
    $logPrefix = Join-Path $logDirectory "$($service.Name)-$([guid]::NewGuid().ToString('N'))"
    $process = Start-Process -FilePath $shellPath -WindowStyle Hidden -WorkingDirectory $projectRoot `
        -ArgumentList @('-NoProfile', '-File', ('"{0}"' -f $launcher), '-Service', $service.Name) `
        -RedirectStandardOutput "$logPrefix.out.log" -RedirectStandardError "$logPrefix.err.log" -PassThru
    $deadline = [datetime]::UtcNow.AddSeconds($TimeoutSeconds)
    do {
        if (Test-WorkbenchService $service) { break }
        if ($process.HasExited -or [datetime]::UtcNow -ge $deadline) {
            throw "$($service.Name) did not become ready. See $logPrefix.err.log and $logPrefix.out.log."
        }
        Start-Sleep -Milliseconds 700
    } while ($true)
    Write-Output "$($service.Name) is ready on port $($service.Port)."
}

Write-Output 'Workbench URL http://127.0.0.1:8010/'
