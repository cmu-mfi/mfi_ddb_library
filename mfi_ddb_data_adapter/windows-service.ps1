# Loaded by setup.bat after argument/platform validation. Windows PowerShell 5.1.
$serviceId = 'MfiDataAdapter'
$serviceDir = Join-Path $toolsDir 'service'
$serviceExe = Join-Path $serviceDir 'MfiDataAdapter.exe'
$serviceXml = Join-Path $serviceDir 'MfiDataAdapter.xml'
$serviceLogs = Join-Path $backend 'logs\service'
$wrapperHash = '05b82d46ad331cc16bdc00de5c6332c1ef818df8ceefcd49c726553209b3a0da'

function Assert-Administrator {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = [Security.Principal.WindowsPrincipal]::new($identity)
    if (!$principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
        throw 'Open Command Prompt/PowerShell as administrator, then rerun this command. Windows service installation/control requires elevation.'
    }
}

function Get-ManagedService {
    $service = Get-CimInstance Win32_Service -Filter "Name='$serviceId'"
    if ($service -and $service.PathName.Trim('"') -ine $serviceExe) {
        throw "Service $serviceId belongs to another checkout ($($service.PathName)). Use that checkout to remove it first."
    }
    return $service
}

function Assert-ServiceWrapper {
    if (!(Test-Path -LiteralPath $serviceExe) -or (Get-FileHash -LiteralPath $serviceExe -Algorithm SHA256).Hash -ne $wrapperHash) {
        throw 'The service wrapper is missing or its checksum is invalid; rerun setup.bat service-install.'
    }
}

function Stop-ManagedService {
    $service = Get-Service -Name $serviceId
    if ($service.Status -ne 'Stopped') {
        Stop-Service -Name $serviceId
        $service.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(60))
    }
}

function Assert-LocalServicePath([string]$path) {
    $drive = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($path))
    if ($drive.DriveType -ne [IO.DriveType]::Fixed) {
        throw "Use a local fixed disk for service files/data: $path. Network shares/mapped drives need a separately configured service Log On account; see README."
    }
}

function Get-LocalFilesDirectories([string]$python, [string]$database) {
    $result = & $python '-c' 'import sys,json; sys.path.insert(0,sys.argv[1]); from app.services.service_preflight import local_files_directories; print(json.dumps(local_files_directories(sys.argv[2],sys.argv[1])))' $backend $database
    if ($LASTEXITCODE -ne 0) { throw 'Could not check the saved Local Files directories. Correct their configuration/paths before installing the service.' }
    return @($result | ConvertFrom-Json)
}

function Read-ServiceSettings {
    if (!(Test-Path -LiteralPath $serviceXml)) { throw 'Service configuration is missing; rerun setup.bat service-install.' }
    $document = [xml](Get-Content -LiteralPath $serviceXml -Raw)
    return @{
        port = [int]$document.service.env.Where({ $_.name -eq 'MFI_DAA_SERVICE_PORT' }).value
        database = [string]$document.service.env.Where({ $_.name -eq 'MFI_DAA_DB_PATH' }).value
    }
}

function Test-ServiceReady([int]$timeoutSeconds = 60) {
    $service = Get-ManagedService
    if (!$service) { throw 'Service is not installed. Run setup.bat service-install as administrator.' }
    if ($service.StartMode -ne 'Auto') { throw 'The service is not set to automatic startup; rerun setup.bat service-install.' }
    $settings = Read-ServiceSettings
    $url = "http://127.0.0.1:$($settings.port)"
    $deadline = [DateTime]::UtcNow.AddSeconds($timeoutSeconds)
    do {
        if ((Get-Service -Name $serviceId).Status -ne 'Running') {
            throw "Service is not running. Inspect $serviceLogs and backend\logs\app.log, then run setup.bat service-start."
        }
        try {
            $ui = Invoke-WebRequest "$url/" -UseBasicParsing -TimeoutSec 2
            $health = Invoke-RestMethod "$url/api/connections/health" -TimeoutSec 2
            if ($ui.StatusCode -eq 200 -and $ui.Content -match '<html' -and $health.status -eq 'healthy') {
                Write-Host "Service $serviceId is running (automatic startup).`nUI: $url`nAPI: $url/api/docs`nDatabase: $($settings.database)`nService logs: $serviceLogs"
                Write-Host "Connections: $($health.active_connections) saved, $($health.streaming_connections) streaming. Network/device recovery may still be pending."
                return
            }
        } catch { Write-Verbose $_.Exception.Message }
        Start-Sleep -Milliseconds 500
    } while ([DateTime]::UtcNow -lt $deadline)
    throw "Service started but UI/API readiness checks failed. Inspect $serviceLogs and backend\logs\app.log."
}

function Write-ServiceConfig([string]$python, [int]$port, [string]$database) {
    # Build XML with DOM APIs so spaces, ampersands and non-ASCII paths are safe.
    $document = [xml]'<service />'
    $root = $document.DocumentElement
    $values = [ordered]@{
        id = $serviceId
        name = 'MFI Data Adapter App'
        description = 'Local data adapter UI/API with saved streaming connection recovery.'
        executable = $python
        arguments = "-m uvicorn app.service:create_app --factory --host 127.0.0.1 --port $port --workers 1 --timeout-graceful-shutdown 25"
        workingdirectory = $backend
        startmode = 'Automatic'
        delayedAutoStart = 'true'
        depend = 'Tcpip'
        stoptimeout = '45 sec'
        logpath = $serviceLogs
        resetfailure = '1 hour'
    }
    foreach ($name in $values.Keys) {
        $element = $document.CreateElement($name)
        $element.InnerText = $values[$name]
        $root.AppendChild($element) | Out-Null
    }
    foreach ($delay in @('10 sec', '30 sec', '60 sec')) {
        $element = $document.CreateElement('onfailure')
        $element.SetAttribute('action', 'restart')
        $element.SetAttribute('delay', $delay)
        $root.AppendChild($element) | Out-Null
    }
    $account = $document.CreateElement('serviceaccount')
    foreach ($entry in @{domain='NT AUTHORITY'; user='LocalService'}.GetEnumerator()) {
        $element = $document.CreateElement($entry.Key)
        $element.InnerText = $entry.Value
        $account.AppendChild($element) | Out-Null
    }
    $root.AppendChild($account) | Out-Null
    foreach ($entry in @{
        MFI_DAA_DB_PATH=$database; MFI_DAA_RESUME_CONNECTIONS='1'
        MFI_DAA_SERVICE_PORT="$port"; PYTHONUNBUFFERED='1'; PYTHONDONTWRITEBYTECODE='1'
    }.GetEnumerator()) {
        $element = $document.CreateElement('env')
        $element.SetAttribute('name', $entry.Key)
        $element.SetAttribute('value', $entry.Value)
        $root.AppendChild($element) | Out-Null
    }
    $log = $document.CreateElement('log')
    $log.SetAttribute('mode', 'roll-by-size')
    foreach ($entry in @{sizeThreshold='10240'; keepFiles='8'}.GetEnumerator()) {
        $element = $document.CreateElement($entry.Key)
        $element.InnerText = $entry.Value
        $log.AppendChild($element) | Out-Null
    }
    $root.AppendChild($log) | Out-Null
    $document.Save($serviceXml + '.tmp')
    Move-Item -LiteralPath ($serviceXml + '.tmp') -Destination $serviceXml -Force
}

function Install-ManagedService([string]$python, [int]$port, [string]$database) {
    Assert-Administrator
    Assert-LocalServicePath $moduleDir
    Assert-LocalServicePath $database
    if ((Split-Path -Parent $database).TrimEnd('\') -eq [IO.Path]::GetPathRoot($database).TrimEnd('\')) {
        throw 'Use a dedicated database directory, such as backend\data; the service will not grant modify permission to an entire drive root.'
    }
    $watchDirectories = @(Get-LocalFilesDirectories $python $database)
    foreach ($directory in $watchDirectories) { Assert-LocalServicePath $directory }
    $existing = Get-ManagedService
    if ($existing) { Stop-ManagedService }
    # Fail before registering a service when the old foreground app owns the port.
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, $port)
    try { $listener.Start() } catch { throw "Port $port is occupied. Stop the foreground app (Ctrl+C), or choose --frontend-port PORT." } finally { $listener.Stop() }
    New-Item -ItemType Directory -Force -Path $serviceDir, $serviceLogs, (Split-Path -Parent $database) | Out-Null
    if (!(Test-Path -LiteralPath $serviceExe) -or (Get-FileHash -LiteralPath $serviceExe -Algorithm SHA256).Hash -ne $wrapperHash) {
        $temporary = $serviceExe + '.download'
        Download 'https://github.com/winsw/winsw/releases/download/v2.12.0/WinSW-x64.exe' $temporary
        if ((Get-FileHash -LiteralPath $temporary -Algorithm SHA256).Hash -ne $wrapperHash) {
            Remove-Item -LiteralPath $temporary -Force
            throw 'WinSW checksum mismatch. Service was not installed; rerun setup.'
        }
        Move-Item -LiteralPath $temporary -Destination $serviceExe -Force
    }
    Write-ServiceConfig $python $port $database
    # Grant only runtime reads plus writes to SQLite and log directories. SID
    # notation works on localized Windows too.
    Run 'icacls.exe' @($moduleDir, '/grant', '*S-1-5-19:(OI)(CI)RX', '/T', '/Q')
    foreach ($directory in @((Split-Path -Parent $database), (Join-Path $backend 'logs'))) {
        Run 'icacls.exe' @($directory, '/grant', '*S-1-5-19:(OI)(CI)M', '/T', '/Q')
    }
    foreach ($directory in $watchDirectories) {
        # Local Files creates a starter file as well as reading source files.
        Write-Host "Granting LocalService read/write access to saved Local Files directory: $directory"
        Run 'icacls.exe' @($directory, '/grant', '*S-1-5-19:(OI)(CI)(RX,W)', '/T', '/Q')
    }
    if (!$existing) { Run $serviceExe @('install') }
    # WinSW 2 reads runtime XML on each start. Update SCM settings explicitly;
    # keep an administrator-selected Log On account when updating the service.
    Run 'sc.exe' @('config', $serviceId, 'start=', 'delayed-auto')
    Run 'sc.exe' @('failure', $serviceId, 'reset=', '3600', 'actions=', 'restart/10000/restart/30000/restart/60000')
    Run 'sc.exe' @('failureflag', $serviceId, '1')
    Start-Service -Name $serviceId
    Test-ServiceReady
    Write-Host 'Saved streaming adapters retry automatically when the remote broker is available. Stopped/paused adapters stay stopped.'
    Write-Host 'Saved Local Files folders have service read/write access. For new folders or network shares, see README Windows service permissions.'
}

function Invoke-ServiceAction([string]$action) {
    $service = Get-ManagedService
    if (!$service) { throw 'Service is not installed. Run setup.bat service-install as administrator.' }
    if ($action -eq 'service-status') {
        Test-ServiceReady
        return
    }
    Assert-Administrator
    switch ($action) {
        'service-stop' { Stop-ManagedService; Write-Host 'Service stopped. It will start again on the next boot.' }
        'service-start' { Start-Service -Name $serviceId; Test-ServiceReady }
        'service-restart' { Stop-ManagedService; Start-Service -Name $serviceId; Test-ServiceReady }
        'service-remove' {
            Assert-ServiceWrapper
            Stop-ManagedService
            Run $serviceExe @('uninstall')
            Write-Host 'Service removed. The installation, saved connections and logs are retained.'
        }
    }
}
