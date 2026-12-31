param(
    [ValidateSet('Memory','Postgres','RabbitMQ')][string]$Mode = 'Postgres',
    [ValidateRange(1,1000)][int]$Clients = 20,
    [ValidateRange(1,1000)][int]$Writers = 4,
    [ValidateRange(1,1000)][int]$Rooms = 1,
    [ValidateRange(1,100000)][int]$Messages = 100,
    [ValidateRange(1,32)][int]$SetupWorkers = 8,
    [ValidateRange(1,60)][int]$DrainSeconds = 5,
    [ValidateRange(1,900)][int]$TimeoutSeconds = 180,
    [ValidateRange(1,8)][int]$RelayWorkers = 4,
    [ValidateRange(1,8)][int]$ConsumerWorkers = 4
)

$ErrorActionPreference = 'Stop'
if ($Writers -gt $Clients -or $Rooms -gt $Writers -or $Rooms -gt $Messages -or ([long]$Clients * $Messages) -gt 2000000) {
    throw 'Invalid workload size. See cmd/pulsebench -help.'
}
$root = Split-Path -Parent $PSScriptRoot
$dsn = ''
if ($Mode -ne 'Memory') {
    $cfg = ConvertFrom-StringData (Get-Content -Raw -LiteralPath (Join-Path $root '.env.local'))
    if (-not $cfg.TEST_DATABASE_URL -or $cfg.TEST_DATABASE_URL -eq $cfg.DATABASE_URL) {
        throw 'A separate TEST_DATABASE_URL is required.'
    }
    $dsn = $cfg.TEST_DATABASE_URL
    if ($Mode -eq 'RabbitMQ' -and (-not $cfg.TEST_AMQP_URL -or $cfg.TEST_AMQP_URL -eq $cfg.PULSE_AMQP_URL)) {
        throw 'Dedicated TEST_AMQP_URL distinct from development broker URL required.'
    }
}
$names = @('DATABASE_URL','TEST_DATABASE_URL','PULSE_ADDR','PULSE_BENCHMARK','PULSE_AMQP_URL','PULSE_MQ_QUEUE','TEST_AMQP_URL','PULSE_MQ_RELAY_WORKERS','PULSE_MQ_CONSUMER_WORKERS','PULSE_REDIS_URL','PULSE_REDIS_NAMESPACE','PULSE_CLUSTER_DIAGNOSTICS','PULSE_CLUSTER_TARGETED')
$old = @{}
foreach ($name in $names) { $old[$name] = [Environment]::GetEnvironmentVariable($name,'Process') }
$server = $null
Push-Location $root
try {
    $bin = Join-Path $root 'bin'
    $outDir = Join-Path $root 'dataenchmarks'
    New-Item -ItemType Directory -Path $bin,$outDir -Force | Out-Null
    $stamp = (Get-Date -Format 'yyyyMMdd-HHmmss') + '-' + ([guid]::NewGuid().ToString('N').Substring(0,8))
    $result = Join-Path $outDir "$stamp-$Mode-c$Clients-w$Writers-r$Rooms-m$Messages.json"
    $serverExe = Join-Path $bin 'pulsebench-server.exe'
    $runnerExe = Join-Path $bin 'pulsebench.exe'
    go build -o $serverExe ./cmd/pulseim
    if ($LASTEXITCODE -ne 0) { throw 'Server build failed.' }
    go build -o $runnerExe ./cmd/pulsebench
    if ($LASTEXITCODE -ne 0) { throw 'Benchmark build failed.' }
    # Allocate a loopback port dynamically; if another process wins the small
    # bind race the child exits and the run fails instead of changing ports.
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,0)
    $listener.Start()
    $port = $listener.LocalEndpoint.Port
    $listener.Stop()
    $env:PULSE_ADDR = "127.0.0.1:$port"
    $env:PULSE_BENCHMARK = '1'
    $env:DATABASE_URL = $dsn
    $env:TEST_DATABASE_URL = $dsn
    $env:PULSE_AMQP_URL = ''
    $env:PULSE_MQ_QUEUE = ''
    $env:PULSE_REDIS_URL = ''
    $env:PULSE_REDIS_NAMESPACE = ''
    $env:PULSE_CLUSTER_DIAGNOSTICS = ''
    $env:PULSE_CLUSTER_TARGETED = ''
    if ($Mode -eq 'RabbitMQ') {
        $env:TEST_AMQP_URL = $cfg.TEST_AMQP_URL
        $env:PULSE_AMQP_URL = $cfg.TEST_AMQP_URL
        $env:PULSE_MQ_QUEUE = 'pulseim.bench.' + [guid]::NewGuid().ToString('N')
        $env:PULSE_MQ_RELAY_WORKERS = "$RelayWorkers"
        $env:PULSE_MQ_CONSUMER_WORKERS = "$ConsumerWorkers"
    }
    $expectedMode = if ($Mode -eq 'RabbitMQ') { 'postgres-mq' } else { $Mode.ToLowerInvariant() }
    $server = Start-Process -FilePath $serverExe -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $outDir "$stamp.stdout.log") -RedirectStandardError (Join-Path $outDir "$stamp.stderr.log")
    $base = "http://127.0.0.1:$port"
    $ready = $false
    for ($i=0; $i -lt 100; $i++) {
        if ($server.HasExited) { throw 'Isolated benchmark server exited; inspect local stderr log.' }
        try {
            $metrics = Invoke-RestMethod "$base/internal/benchmark" -TimeoutSec 1
            if ($metrics.mode -eq $expectedMode -and -not $server.HasExited) { $ready = $true; break }
        } catch {}
        Start-Sleep -Milliseconds 100
    }
    if (-not $ready) { throw 'Benchmark server readiness timeout.' }
    $json = & $runnerExe -url $base -clients $Clients -writers $Writers -rooms $Rooms -messages $Messages -setup-workers $SetupWorkers -drain "${DrainSeconds}s" -timeout "${TimeoutSeconds}s"
    $exit = $LASTEXITCODE
    $json | Set-Content -LiteralPath $result -Encoding UTF8
    $json
    Write-Host "Local report: $result"
    if ($exit -ne 0) { throw "Benchmark failed (exit $exit); inspect JSON report." }
} finally {
    if ($server -and -not $server.HasExited) { Stop-Process -Id $server.Id }
    foreach ($name in $names) { [Environment]::SetEnvironmentVariable($name,$old[$name],'Process') }
    Pop-Location
}
