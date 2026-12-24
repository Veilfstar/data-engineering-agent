param(
    [Parameter(Mandatory)][ValidateSet('api', 'web', 'tui', 'data')][string]$Service
)

$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
if ($Service -eq 'data') {
    Push-Location -LiteralPath $root
    try {
        & './.venv/Scripts/python.exe' -m uvicorn platform_app.api:app --host 127.0.0.1 --port 8011
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } finally {
        Pop-Location
    }
    return
}
$uiRoot = Join-Path $root 'ui-platform'
Push-Location -LiteralPath $uiRoot
try {
    $envFile = Join-Path $uiRoot '.env'
    if (-not (Test-Path -LiteralPath $envFile)) {
        $secret = node -p "require('node:crypto').randomBytes(32).toString('hex')"
        if ($LASTEXITCODE -ne 0) { throw 'Node.js could not generate a local session secret.' }
        @(
            'API_HOST=127.0.0.1'
            'API_PORT=8787'
            'AUTH_PUBLIC_BASE_URL=http://127.0.0.1:8010'
            'AUTH_REGISTRATION_MODE=open'
            'AUTH_EMAIL_DELIVERY=test'
            "AUTH_SESSION_SECRET=$secret"
        ) | Set-Content -LiteralPath $envFile -Encoding utf8
    }
    if ($Service -eq 'api') {
        if (-not $env:STORAGE_ROOT_DIR) { $env:STORAGE_ROOT_DIR = Join-Path $uiRoot 'storage' }
        $env:API_HOST = '127.0.0.1'
        $env:AUTH_ALLOW_UNVERIFIED_LOCAL_LOGIN = 'true'
        $env:WORKBENCH_PROJECT_ROOT = $root
        & node './scripts/export-project-skills.mjs'
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        & npm.cmd --workspace @datafoundry/api run start
    } elseif ($Service -eq 'tui') {
        & npm.cmd --workspace @datafoundry/tui run start -- --runtime-url http://127.0.0.1:8010/api/copilotkit
    } else {
        $env:NEXT_TELEMETRY_DISABLED = '1'
        & npm.cmd --workspace @datafoundry/web run dev -- --hostname 127.0.0.1 --port 8010
    }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
} finally {
    Pop-Location
}
