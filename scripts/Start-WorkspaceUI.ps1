param(
    [Parameter(Mandatory)][ValidateSet('api', 'web')][string]$Service
)

$ErrorActionPreference = 'Stop'
$uiRoot = Join-Path (Split-Path $PSScriptRoot -Parent) 'ui-platform'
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
        & npm.cmd --workspace @datafoundry/api run start
    } else {
        $env:NEXT_TELEMETRY_DISABLED = '1'
        & npm.cmd --workspace @datafoundry/web run dev -- --hostname 127.0.0.1 --port 8010
    }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
} finally {
    Pop-Location
}
