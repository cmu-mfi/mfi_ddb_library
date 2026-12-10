@echo off
setlocal
rem Run from an administrator terminal after setup.bat has installed the app.
rem Usage: setup-service.bat [install|start|stop|restart|status|uninstall]
set "MFI_DAA_SERVICE_SETUP_FILE=%~f0"
set "MFI_DAA_SERVICE_SETUP_ARGS=%*"
powershell.exe -NoProfile -ExecutionPolicy Bypass -Command "$text=[IO.File]::ReadAllText($env:MFI_DAA_SERVICE_SETUP_FILE); $marker='# POWERSHELL'+' BEGIN'; & ([ScriptBlock]::Create($text.Substring($text.IndexOf($marker)+$marker.Length)))"
set "serviceExit=%errorlevel%"
if "%~1"=="" pause
exit /b %serviceExit%
# POWERSHELL BEGIN
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$moduleDir = Split-Path -Parent $env:MFI_DAA_SERVICE_SETUP_FILE
$setup = Join-Path $moduleDir 'setup.bat'
$backend = Join-Path $moduleDir 'data_adapter_app\backend'
$serviceDir = Join-Path $moduleDir '.tools\service'
$serviceExe = Join-Path $serviceDir 'MfiDataAdapter.exe'
$serviceXml = Join-Path $serviceDir 'MfiDataAdapter.xml'
$logDir = Join-Path $backend 'logs\service'
$serviceId = 'MfiDataAdapter'
# Official WinSW v2.12.0 / WinSW-x64.exe; no separate .NET installation needed.
$wrapperHash = '05b82d46ad331cc16bdc00de5c6332c1ef818df8ceefcd49c726553209b3a0da'

function Run([string]$command, [string[]]$commandArgs) {
    & $command @commandArgs
    if ($LASTEXITCODE -ne 0) { throw "Command failed (exit $LASTEXITCODE): $command" }
}

function Get-AppService {
    $service = Get-CimInstance Win32_Service -Filter "Name='$serviceId'"
    if ($service -and $service.PathName.Trim('"') -ine $serviceExe) {
        throw "Service $serviceId belongs to another checkout: $($service.PathName). Uninstall it from that checkout first."
    }
    return $service
}

function Stop-AppService {
    $service = Get-Service -Name $serviceId
    if ($service.Status -ne 'Stopped') {
        Stop-Service -Name $serviceId
        $service.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(60))
    }
}

function Wait-AppReady {
    $deadline = [DateTime]::UtcNow.AddSeconds(60)
    do {
        if ((Get-Service -Name $serviceId).Status -ne 'Running') {
            throw "Service is not running. Check $logDir and backend\logs\app.log."
        }
        try {
            $api = Invoke-RestMethod 'http://127.0.0.1:8000/' -TimeoutSec 2
            $ui = Invoke-WebRequest 'http://127.0.0.1:3000/' -UseBasicParsing -TimeoutSec 2
            if ($api.status -eq 'healthy' -and $ui.StatusCode -eq 200) {
                Write-Host 'Service is running. UI: http://127.0.0.1:3000 | API: http://127.0.0.1:8000/docs'
                return
            }
        } catch { Write-Verbose $_.Exception.Message }
        Start-Sleep -Milliseconds 500
    } while ([DateTime]::UtcNow -lt $deadline)
    throw "UI/API did not become ready within 60 seconds. Check $logDir and backend\logs\app.log."
}

function Write-ServiceConfig([string]$database) {
    $document = [xml]'<service />'
    $values = [ordered]@{
        id = $serviceId
        name = 'MFI Data Adapter App'
        description = 'Runs the existing data adapter app launcher at Windows startup.'
        executable = $commandShell
        arguments = ('/d /s /c ""' + $setup + '" start"')
        workingdirectory = $moduleDir
        startmode = 'Automatic'
        delayedAutoStart = 'true'
        stoptimeout = '45 sec'
        logpath = $logDir
    }
    foreach ($name in $values.Keys) {
        $element = $document.CreateElement($name)
        $element.InnerText = $values[$name]
        $document.DocumentElement.AppendChild($element) | Out-Null
    }
    # DOM APIs escape spaces/ampersands/non-ASCII paths safely.
    foreach ($entry in @{MFI_DAA_DB_PATH=$database; PYTHONUNBUFFERED='1'}.GetEnumerator()) {
        $element = $document.CreateElement('env')
        $element.SetAttribute('name', $entry.Key)
        $element.SetAttribute('value', $entry.Value)
        $document.DocumentElement.AppendChild($element) | Out-Null
    }
    $log = $document.CreateElement('log')
    $log.SetAttribute('mode', 'roll-by-size')
    $document.DocumentElement.AppendChild($log) | Out-Null
    $document.Save($serviceXml + '.tmp')
    Move-Item -LiteralPath ($serviceXml + '.tmp') -Destination $serviceXml -Force
}

try {
    $arguments = @($env:MFI_DAA_SERVICE_SETUP_ARGS -split '\s+' | Where-Object { $_ })
    if ($arguments.Count -eq 1 -and $arguments[0] -in @('--help', '-h', '/?')) {
        Write-Host 'Usage: setup-service.bat [install|start|stop|restart|status|uninstall]'
        Write-Host '  install (default): check the existing setup.bat installation, register and start the service.'
        Write-Host '  start/stop/restart: control the installed Windows service.'
        Write-Host '  status: show its state/startup mode; check UI/API when running.'
        Write-Host '  uninstall: remove the service; retain application files, database and logs.'
        Write-Host 'Run setup.bat install first. Stop the foreground app with Ctrl+C before installing this service.'
        Write-Host 'Run all actions except status/help in an administrator terminal.'
        Write-Host 'The service runs setup.bat start on ports 8000/3000, starts automatically after boot, and restarts after failure.'
        Write-Host 'It runs as LocalSystem by default. Use services.msc > MFI Data Adapter App > Log On to choose another account.'
        Write-Host 'Set MFI_DAA_DB_PATH before install if your existing app uses a custom database.'
        Write-Host 'Keep the checkout in place. Logs: data_adapter_app\backend\logs\service.'
        exit 0
    }
    $action = 'install'
    if ($arguments.Count -gt 0) { $action = $arguments[0].ToLowerInvariant() }
    if ($arguments.Count -gt 1 -or $action -notin @('install', 'start', 'stop', 'restart', 'status', 'uninstall')) {
        throw 'Invalid arguments. Run setup-service.bat --help.'
    }
    if ($env:OS -ne 'Windows_NT' -or [IntPtr]::Size -ne 8 -or $env:PROCESSOR_ARCHITECTURE -ne 'AMD64') {
        throw 'Use x86-64 Windows with 64-bit Windows PowerShell 5.1 or newer.'
    }
    $commandShell = Join-Path ([Environment]::SystemDirectory) 'cmd.exe'
    $service = Get-AppService
    if ($action -eq 'status') {
        if (!$service) { throw 'Service is not installed. Run setup-service.bat install.' }
        Write-Host "Service: $serviceId | State: $($service.State) | Startup: $($service.StartMode) | Account: $($service.StartName)"
        if ($service.State -eq 'Running') { Wait-AppReady }
        exit 0
    }
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = [Security.Principal.WindowsPrincipal]::new($identity)
    if (!$principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
        throw 'Open Command Prompt/PowerShell as administrator, then rerun this command.'
    }
    if ($action -eq 'install') {
        if (!(Test-Path -LiteralPath $setup)) { throw 'Keep setup-service.bat beside the existing setup.bat.' }
        if ($service) { Stop-AppService }
        Run $setup @('check')
        foreach ($port in @(8000, 3000)) {
            $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, $port)
            try { $listener.Start() } catch { throw "Port $port is occupied. Stop the foreground app (Ctrl+C) before installing the service." } finally { $listener.Stop() }
        }
        New-Item -ItemType Directory -Force -Path $serviceDir, $logDir | Out-Null
        if (!(Test-Path -LiteralPath $serviceExe) -or (Get-FileHash -LiteralPath $serviceExe -Algorithm SHA256).Hash -ne $wrapperHash) {
            $ProgressPreference = 'SilentlyContinue'
            [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
            $download = $serviceExe + '.download'
            Invoke-WebRequest 'https://github.com/winsw/winsw/releases/download/v2.12.0/WinSW-x64.exe' -UseBasicParsing -OutFile $download
            if ((Get-FileHash -LiteralPath $download -Algorithm SHA256).Hash -ne $wrapperHash) {
                Remove-Item -LiteralPath $download -Force
                throw 'WinSW checksum mismatch. Service was not installed.'
            }
            Move-Item -LiteralPath $download -Destination $serviceExe -Force
        }
        $database = Join-Path $backend 'data\connections.db'
        if ($env:MFI_DAA_DB_PATH) {
            if ([IO.Path]::IsPathRooted($env:MFI_DAA_DB_PATH)) { $database = $env:MFI_DAA_DB_PATH }
            else { $database = Join-Path $backend $env:MFI_DAA_DB_PATH }
        } elseif ($service -and (Test-Path -LiteralPath $serviceXml)) {
            $previous = [xml](Get-Content -LiteralPath $serviceXml -Raw)
            $database = [string]$previous.service.env.Where({ $_.name -eq 'MFI_DAA_DB_PATH' }).value
            if (!$database) { throw 'Existing service database path is missing. Set MFI_DAA_DB_PATH and retry.' }
        }
        Write-ServiceConfig ([IO.Path]::GetFullPath($database))
        if (!$service) { Run $serviceExe @('install') }
        # Apply recovery on reruns too, preserving an existing Log On account.
        Run 'sc.exe' @('config', $serviceId, 'start=', 'delayed-auto')
        Run 'sc.exe' @('failure', $serviceId, 'reset=', '3600', 'actions=', 'restart/10000/restart/30000/restart/60000')
        Run 'sc.exe' @('failureflag', $serviceId, '1')
        Start-Service -Name $serviceId
        Wait-AppReady
        Write-Host 'Installed with automatic delayed startup and recovery after 10, 30, then 60 seconds on repeated failures.'
        exit 0
    }
    if (!$service) { throw 'Service is not installed. Run setup-service.bat install.' }
    switch ($action) {
        'start' { Start-Service -Name $serviceId; Wait-AppReady }
        'stop' { Stop-AppService; Write-Host 'Service stopped. Automatic startup remains enabled for the next boot.' }
        'restart' { Stop-AppService; Start-Service -Name $serviceId; Wait-AppReady }
        'uninstall' {
            if (!(Test-Path -LiteralPath $serviceExe) -or (Get-FileHash -LiteralPath $serviceExe -Algorithm SHA256).Hash -ne $wrapperHash) {
                throw 'Service wrapper is missing or damaged. Use sc.exe delete MfiDataAdapter after stopping the service.'
            }
            Stop-AppService
            Run $serviceExe @('uninstall')
            Write-Host 'Service removed. Application files, database and logs are retained.'
        }
    }
} catch {
    [Console]::Error.WriteLine("Service setup failed: $($_.Exception.Message)")
    exit 1
}
