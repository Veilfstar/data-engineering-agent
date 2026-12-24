param([Parameter(Mandatory)][ValidateSet('seed', 'rest', 'mcp')][string]$Service)

$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$runtime = Join-Path $root 'services/semantic-graph/.venv/Scripts'
$state = Join-Path $root 'ui-platform/storage/semantic-graph'
$env:OPENAI_API_KEY = ''
$null = New-Item -ItemType Directory -Force -Path $state
Push-Location -LiteralPath $state
try {
    switch ($Service) {
        'seed' { & (Join-Path $runtime 'python.exe') (Join-Path $PSScriptRoot 'seed_semantic_graph.py') }
        'rest' { & (Join-Path $runtime 'datalink.exe') api --host 127.0.0.1 --port 18081 }
        'mcp' { & (Join-Path $runtime 'datalink.exe') serve --host 127.0.0.1 --port 18080 --transport streamable-http --db (Join-Path $state 'datalink.db') }
    }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
} finally {
    Pop-Location
}
