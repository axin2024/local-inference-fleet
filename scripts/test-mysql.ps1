param(
    [Parameter(Mandatory)][string]$MySQLBin,
    [ValidateSet('Integration','Engine','Capacity','Classification','Upgrade','Nodes')][string]$Scenario = 'Integration',
    [string]$Model,
    [string]$Candidate,
    [string]$Engine,
    [string]$EngineVersion,
    [string]$Evidence,
    [string]$Previous,
    [int]$PreviousSchema = 0,
    [int]$Duration = 900,
    [int]$Warmup = 180,
    [int]$Repeat = 3,
    [string]$Device = 'Local CPU',
    [ValidateSet('fixed','elastic')][string]$Policy,
    [int]$OutageAt = 0,
    [switch]$Quality,
    [switch]$VerifyWorkbench
)

$ErrorActionPreference = 'Stop'
$project = Split-Path $PSScriptRoot -Parent
$mysqlBinPath = (Resolve-Path -LiteralPath $MySQLBin).Path
$mysql = Join-Path $mysqlBinPath 'mysql.exe'
$mysqladmin = Join-Path $mysqlBinPath 'mysqladmin.exe'
$mysqld = Join-Path $mysqlBinPath 'mysqld.exe'
$root = (New-Item -ItemType Directory -Force -Path (Join-Path $project '.local')).FullName
$name = 'mysql-' + [guid]::NewGuid().ToString('N')
$fixture = (New-Item -ItemType Directory -Path (Join-Path $root $name)).FullName
$data = (New-Item -ItemType Directory -Path (Join-Path $fixture 'data')).FullName
$init = Join-Path $fixture 'init.sql'
$password = [guid]::NewGuid().ToString('N')
$rootPassword = [guid]::NewGuid().ToString('N')
$listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$listener.Start()
try { $port = $listener.LocalEndpoint.Port } finally { $listener.Stop() }
$argsForMySQL = @('--no-defaults', '--mysqlx=OFF', '--innodb-buffer-pool-size=48M', '--max-connections=28',
    ('--basedir="{0}"' -f (Split-Path $mysqlBinPath -Parent)), ('--datadir="{0}"' -f $data),
    ('--log-error="{0}/mysql.log"' -f $fixture))
$client = @('--no-defaults', '--protocol=TCP', '--host=127.0.0.1', "--port=$port")
$variables = @{
    MYSQL_PWD = $password
    FLEET_TEST_DSN = "fleet_test:$password@tcp(127.0.0.1:$port)/fleet_test"
}
if ($Scenario -eq 'Integration') {
    $variables.FLEET_TEST_APPLICATION_DSN = "fleet_test:$password@tcp(127.0.0.1:$port)/fleet_application"
}
if ($Scenario -eq 'Upgrade') {
    $variables.FLEET_RESTORE_DSN = "fleet_test:$password@tcp(127.0.0.1:$port)/fleet_restore"
}
if ($Scenario -eq 'Nodes') { $variables.FLEET_TEST_NODE_BROWSER = '1' }
$original = @{}
$process = $null
foreach ($item in $variables.Keys) { $original[$item] = [Environment]::GetEnvironmentVariable($item, 'Process') }
try {
    $initial = Start-Process -FilePath $mysqld -ArgumentList ($argsForMySQL + '--initialize-insecure') -PassThru -Wait -WindowStyle Hidden
    if ($initial.ExitCode -ne 0) { throw 'Unable to initialize disposable MySQL' }
    @"
ALTER USER 'root'@'localhost' IDENTIFIED BY '$rootPassword';
CREATE DATABASE fleet_test CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE USER 'fleet_test'@'127.0.0.1' IDENTIFIED BY '$password';
GRANT ALL ON fleet_test.* TO 'fleet_test'@'127.0.0.1';
"@ | Set-Content -LiteralPath $init -Encoding ascii
    if ($Scenario -eq 'Integration') {
        @'
CREATE DATABASE fleet_application CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
GRANT ALL ON fleet_application.* TO 'fleet_test'@'127.0.0.1';
'@ | Add-Content -LiteralPath $init -Encoding ascii
    }
    if ($Scenario -eq 'Upgrade') {
        @'
CREATE DATABASE fleet_restore CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
GRANT ALL ON fleet_restore.* TO 'fleet_test'@'127.0.0.1';
'@ | Add-Content -LiteralPath $init -Encoding ascii
    }
    $process = Start-Process -FilePath $mysqld -ArgumentList ($argsForMySQL + @('--bind-address=127.0.0.1', "--port=$port", ('--init-file="{0}"' -f $init))) -PassThru -WindowStyle Hidden
    foreach ($item in $variables.Keys) { [Environment]::SetEnvironmentVariable($item, $variables[$item], 'Process') }
    $version = $null
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
        if ($process.HasExited) { throw 'Disposable MySQL exited before startup' }
        $version = & $mysql @client --user=fleet_test --database=fleet_test --batch --skip-column-names '--execute=SELECT VERSION()' 2>$null
        if ($LASTEXITCODE -eq 0 -and $version) { break }
        Start-Sleep -Milliseconds 250
    }
    if (-not ($version -match '^8\.4\.')) { throw 'Could not reach the disposable MySQL 8.4 server' }
    Remove-Item -LiteralPath $init
    Write-Output "Disposable MySQL $version"
    Push-Location $project
    try {
        if ($Scenario -eq 'Integration') {
            go test -count=1 -timeout 4m -v ./...
            if ($LASTEXITCODE -ne 0) { throw 'Fleet integration tests failed.' }
        } elseif ($Scenario -eq 'Nodes') {
            go test -count=1 -timeout 2m -v ./internal/api -run '^TestMySQLNodeWorkbench$'
            if ($LASTEXITCODE -ne 0) { throw 'Fleet nodes browser test failed.' }
        } elseif ($Scenario -eq 'Classification') {
            if (!$Engine -or !$Model -or !$EngineVersion -or !$Evidence) { throw 'Classification requires Engine, EngineVersion, Model and Evidence.' }
            python (Join-Path $PSScriptRoot 'classification-engine.py') --fixture $fixture --engine $Engine --engine-version $EngineVersion --model $Model --evidence $Evidence --device $Device
            if ($LASTEXITCODE -ne 0) { throw 'Batch classification engine checks failed.' }
        } elseif ($Scenario -in 'Engine','Capacity') {
            if (!$Engine -or !$Model -or !$Candidate -or !$EngineVersion -or !$Evidence) {
                throw 'Engine scenario requires Engine, EngineVersion, Model, Candidate and Evidence.'
            }
            $runner = 'rehearsal.py'
            $options = @()
            if ($Scenario -eq 'Capacity') {
                $runner = 'capacity-rehearsal.py'
                $options = @('--warmup', $Warmup, '--repeat', $Repeat, '--device', $Device)
                if ($Policy) { $options += @('--policy', $Policy) }
                if ($OutageAt) { $options += @('--outage-at', $OutageAt) }
                if ($Quality) { $options += '--quality' }
                if ($VerifyWorkbench) { $options += '--verify-workbench' }
            }
            python (Join-Path $PSScriptRoot $runner) --fixture $fixture --engine $Engine --engine-version $EngineVersion `
                --model $Model --candidate $Candidate --evidence $Evidence --duration $Duration @options
            if ($LASTEXITCODE -ne 0) { throw 'Fleet engine rehearsal failed.' }
        } else {
            if (!$Previous -or !$Evidence) { throw 'Upgrade scenario requires Previous and Evidence.' }
            python (Join-Path $PSScriptRoot 'upgrade-rehearsal.py') --fixture $fixture --previous $Previous --mysql-bin $mysqlBinPath --evidence $Evidence --previous-schema $PreviousSchema
            if ($LASTEXITCODE -ne 0) { throw 'Fleet upgrade and restore rehearsal failed.' }
        }
    } finally {
        Pop-Location
    }
} finally {
    if (Test-Path -LiteralPath $init) { Remove-Item -LiteralPath $init }
    if ($process -and !$process.HasExited) {
        $env:MYSQL_PWD = $rootPassword
        & $mysqladmin @client --user=root --connect-timeout=2 shutdown 2>$null
        if (!$process.WaitForExit(5000)) {
            Stop-Process -InputObject $process
            if (!$process.WaitForExit(5000)) { throw 'Disposable MySQL did not terminate' }
        }
    }
    foreach ($item in $original.Keys) { [Environment]::SetEnvironmentVariable($item, $original[$item], 'Process') }
    if (Test-Path -LiteralPath $fixture) {
        $absolute = (Resolve-Path -LiteralPath $fixture).Path
        if ((Split-Path -Parent $absolute) -ne $root -or (Split-Path -Leaf $absolute) -ne $name) {
            throw 'Disposable MySQL cleanup refused the resolved path'
        }
        Remove-Item -LiteralPath $absolute -Force -Recurse
    }
}
