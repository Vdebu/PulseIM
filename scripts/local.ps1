param(
    [ValidateSet('Run', 'Test')]
    [string]$Mode = 'Run'
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$configPath = Join-Path $root '.env.local'
if (-not (Test-Path -LiteralPath $configPath)) {
    throw 'Create .env.local first (see README.md).'
}
$config = ConvertFrom-StringData (Get-Content -Raw -LiteralPath $configPath)
$name = if ($Mode -eq 'Run') { 'DATABASE_URL' } else { 'TEST_DATABASE_URL' }
if (-not $config[$name]) { throw "Missing $name in .env.local." }
if ($Mode -eq 'Test' -and $config.TEST_DATABASE_URL -eq $config.DATABASE_URL) {
    throw 'Use a dedicated disposable test database, not the development database.'
}
$oldValue = [Environment]::GetEnvironmentVariable($name, 'Process')
$oldRequire = $env:PULSE_REQUIRE_POSTGRES_TESTS
Push-Location $root
try {
    [Environment]::SetEnvironmentVariable($name, $config[$name], 'Process')
    if ($Mode -eq 'Run') {
        Push-Location (Join-Path $root 'frontend')
        try {
            if (-not (Test-Path -LiteralPath 'node_modules')) {
                npm ci
                if ($LASTEXITCODE -ne 0) { throw 'Frontend dependency install failed.' }
            }
            npm run build
            if ($LASTEXITCODE -ne 0) { throw 'Frontend build failed.' }
        } finally { Pop-Location }
        go run ./cmd/pulseim
    } else {
        $env:PULSE_REQUIRE_POSTGRES_TESTS = '1'
        go test -v -count=1 ./...
    }
    if ($LASTEXITCODE -ne 0) { throw "PulseIM $Mode failed (exit $LASTEXITCODE)." }
} finally {
    [Environment]::SetEnvironmentVariable($name, $oldValue, 'Process')
    $env:PULSE_REQUIRE_POSTGRES_TESTS = $oldRequire
    Pop-Location
}
