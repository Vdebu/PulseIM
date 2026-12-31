param(
    [ValidateSet('Run', 'Test', 'Message')]
    [string]$Mode = 'Run'
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$configPath = Join-Path $root '.env.local'
if (-not (Test-Path -LiteralPath $configPath)) {
    throw 'Create .env.local first (see README.md).'
}
$config = ConvertFrom-StringData (Get-Content -Raw -LiteralPath $configPath)
$name = if ($Mode -eq 'Test') { 'TEST_DATABASE_URL' } else { 'DATABASE_URL' }
if (-not $config[$name]) { throw "Missing $name in .env.local." }
if ($Mode -eq 'Test' -and $config.TEST_DATABASE_URL -eq $config.DATABASE_URL) {
    throw 'Use a dedicated disposable test database, not the development database.'
}
$oldValue = [Environment]::GetEnvironmentVariable($name, 'Process')
$oldRequire = $env:PULSE_REQUIRE_POSTGRES_TESTS
$oldMqUrl = $env:PULSE_AMQP_URL
$oldMqQueue = $env:PULSE_MQ_QUEUE
$oldRelays = $env:PULSE_MQ_RELAY_WORKERS
$oldConsumers = $env:PULSE_MQ_CONSUMER_WORKERS
$oldTestMq = $env:TEST_AMQP_URL
$oldRequireMq = $env:PULSE_REQUIRE_MQ_TESTS
$oldRedis = $env:PULSE_REDIS_URL
$oldNamespace = $env:PULSE_REDIS_NAMESPACE
$oldTargeted = $env:PULSE_CLUSTER_TARGETED
$oldTestRedis = $env:TEST_REDIS_URL
$oldRequireRedis = $env:PULSE_REQUIRE_REDIS_TESTS
$oldMessageToken = $env:PULSE_MESSAGE_RPC_TOKEN
$oldMessageAddr = $env:PULSE_MESSAGE_RPC_ADDR
$oldMessageListen = $env:PULSE_MESSAGE_LISTEN
Push-Location $root
try {
    [Environment]::SetEnvironmentVariable($name, $config[$name], 'Process')
    if ($Mode -ne 'Test' -and $config.ContainsKey('PULSE_MESSAGE_RPC_TOKEN')) {
        $env:PULSE_MESSAGE_RPC_TOKEN = $config.PULSE_MESSAGE_RPC_TOKEN
    }
    if ($Mode -eq 'Message') {
        if ($config.ContainsKey('PULSE_MESSAGE_LISTEN') -and -not $env:PULSE_MESSAGE_LISTEN) {
            $env:PULSE_MESSAGE_LISTEN = $config.PULSE_MESSAGE_LISTEN
        }
        go run ./cmd/pulsemessage
    } elseif ($Mode -eq 'Run') {
        if ($config.ContainsKey('PULSE_MESSAGE_RPC_ADDR') -and -not $env:PULSE_MESSAGE_RPC_ADDR) {
            $env:PULSE_MESSAGE_RPC_ADDR = $config.PULSE_MESSAGE_RPC_ADDR
        }
        if ($config.ContainsKey('PULSE_AMQP_URL')) { $env:PULSE_AMQP_URL = $config.PULSE_AMQP_URL }
        if ($config.ContainsKey('PULSE_MQ_QUEUE')) { $env:PULSE_MQ_QUEUE = $config.PULSE_MQ_QUEUE }
        if ($config.ContainsKey('PULSE_MQ_RELAY_WORKERS')) { $env:PULSE_MQ_RELAY_WORKERS = $config.PULSE_MQ_RELAY_WORKERS }
        if ($config.ContainsKey('PULSE_MQ_CONSUMER_WORKERS')) { $env:PULSE_MQ_CONSUMER_WORKERS = $config.PULSE_MQ_CONSUMER_WORKERS }
        if ($config.ContainsKey('PULSE_REDIS_URL')) { $env:PULSE_REDIS_URL = $config.PULSE_REDIS_URL }
        if ($config.ContainsKey('PULSE_REDIS_NAMESPACE')) { $env:PULSE_REDIS_NAMESPACE = $config.PULSE_REDIS_NAMESPACE }
        if ($config.ContainsKey('PULSE_CLUSTER_TARGETED')) { $env:PULSE_CLUSTER_TARGETED = $config.PULSE_CLUSTER_TARGETED }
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
        if ($config.ContainsKey('TEST_AMQP_URL')) { $env:TEST_AMQP_URL = $config.TEST_AMQP_URL }
        if ($env:TEST_AMQP_URL) { $env:PULSE_REQUIRE_MQ_TESTS = '1' }
        if ($config.ContainsKey('TEST_REDIS_URL')) { $env:TEST_REDIS_URL = $config.TEST_REDIS_URL }
        if ($env:TEST_REDIS_URL) { $env:PULSE_REQUIRE_REDIS_TESTS = '1' }
        go test -v -count=1 ./...
    }
    if ($LASTEXITCODE -ne 0) { throw "PulseIM $Mode failed (exit $LASTEXITCODE)." }
} finally {
    [Environment]::SetEnvironmentVariable($name, $oldValue, 'Process')
    $env:PULSE_REQUIRE_POSTGRES_TESTS = $oldRequire
    $env:PULSE_AMQP_URL = $oldMqUrl
    $env:PULSE_MQ_QUEUE = $oldMqQueue
    $env:PULSE_MQ_RELAY_WORKERS = $oldRelays
    $env:PULSE_MQ_CONSUMER_WORKERS = $oldConsumers
    $env:TEST_AMQP_URL = $oldTestMq
    $env:PULSE_REQUIRE_MQ_TESTS = $oldRequireMq
    $env:PULSE_REDIS_URL = $oldRedis
    $env:PULSE_REDIS_NAMESPACE = $oldNamespace
    $env:PULSE_CLUSTER_TARGETED = $oldTargeted
    $env:TEST_REDIS_URL = $oldTestRedis
    $env:PULSE_REQUIRE_REDIS_TESTS = $oldRequireRedis
    $env:PULSE_MESSAGE_RPC_TOKEN = $oldMessageToken
    $env:PULSE_MESSAGE_RPC_ADDR = $oldMessageAddr
    $env:PULSE_MESSAGE_LISTEN = $oldMessageListen
    Pop-Location
}
