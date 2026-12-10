# No Pester dependency. Run with Windows PowerShell 5.1 or PowerShell 7:
# powershell.exe -NoProfile -ExecutionPolicy Bypass -File tests\windows-service.Tests.ps1
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$sourceModule = Split-Path -Parent $PSScriptRoot
$temporary = Join-Path ([IO.Path]::GetTempPath()) ('mfi-service-test-' + [guid]::NewGuid())
$moduleDir = Join-Path $temporary 'Lab & data'
$toolsDir = Join-Path $moduleDir '.tools'
$backend = Join-Path $moduleDir 'data_adapter_app\backend'

function Assert([bool]$condition, [string]$message) {
    if (!$condition) { throw "Assertion failed: $message" }
}
function Assert-Throws([scriptblock]$code, [string]$pattern) {
    $message = ''
    try { & $code } catch { $message = $_.Exception.Message }
    Assert ($message -like "*$pattern*") "Expected '$pattern', got '$message'"
}

try {
    $tokens = $null
    $errors = $null
    $batch = [IO.File]::ReadAllText((Join-Path $sourceModule 'setup.bat'))
    $marker = '# POWERSHELL' + ' BEGIN'
    $payload = $batch.Substring($batch.IndexOf($marker) + $marker.Length)
    [void][Management.Automation.Language.Parser]::ParseInput($payload, [ref]$tokens, [ref]$errors)
    Assert ($errors.Count -eq 0) 'Batch PowerShell payload must parse'
    $helper = Join-Path $sourceModule 'windows-service.ps1'
    [void][Management.Automation.Language.Parser]::ParseFile($helper, [ref]$tokens, [ref]$errors)
    Assert ($errors.Count -eq 0) 'Service helper must parse'
    . $helper
    New-Item -ItemType Directory -Force -Path $serviceDir | Out-Null
    $database = Join-Path $backend 'data\connections.db'
    $python = Join-Path $toolsDir 'venvs\3.12\Scripts\python.exe'
    Write-ServiceConfig $python 3011 $database
    $settings = Read-ServiceSettings
    Assert ($settings.port -eq 3011) 'Persist custom port'
    Assert ($settings.database -eq $database) 'Round-trip database path with spaces and ampersand'
    $xml = [xml](Get-Content -LiteralPath $serviceXml -Raw)
    Assert ($xml.service.executable -eq $python) 'Use installed absolute Python path'
    Assert ($xml.service.workingdirectory -eq $backend) 'Keep original backend data/log paths'
    Assert ($xml.service.delayedAutoStart -eq 'true') 'Start after boot without a login'
    Assert ($xml.service.onfailure.Count -eq 3) 'Configure repeated crash recovery'
    Assert ($xml.service.serviceaccount.user -eq 'LocalService') 'Use low-privilege service identity'
    Assert ($xml.service.arguments -match 'app.service:create_app --factory') 'Use production ASGI UI/API'

    function Get-CimInstance { param($ClassName, $Filter) return $script:fakeService }
    $script:fakeService = [pscustomobject]@{PathName='"C:\another checkout\service.exe"'; StartMode='Auto'}
    Assert-Throws { Get-ManagedService } 'belongs to another checkout'
    $script:fakeService.PathName = '"' + $serviceExe + '"'
    Assert ($null -ne (Get-ManagedService)) 'Accept only this checkout service'
    [IO.File]::WriteAllText($serviceExe, 'corrupted wrapper')
    Assert-Throws { Assert-ServiceWrapper } 'checksum is invalid'

    # Exercise installer/lifecycle orchestration with SCM, ACL and download calls
    # replaced. Nothing is registered or changed on the test machine.
    $script:calls = [Collections.Generic.List[string]]::new()
    function Assert-Administrator {}
    function Assert-LocalServicePath { param($path) }
    $watchDirectory = Join-Path $temporary 'Saved watch directory'
    function Get-LocalFilesDirectories { param($python, $database) return @($watchDirectory) }
    function Stop-ManagedService { $script:calls.Add('stop') }
    function Download { param($url, $destination) [IO.File]::WriteAllText($destination, 'official wrapper'); $script:calls.Add('download') }
    $script:downloadHash = $wrapperHash
    function Get-FileHash {
        param($LiteralPath, $Algorithm)
        $hash = $wrapperHash
        if ($LiteralPath -like '*.download') { $hash = $script:downloadHash }
        return [pscustomobject]@{Hash=$hash}
    }
    function Run { param($command, $commandArgs) $script:calls.Add($command + ' ' + ($commandArgs -join ' ')) }
    function Start-Service { param($Name) $script:calls.Add('start') }
    $readiness = (Get-Command Test-ServiceReady).ScriptBlock
    function Test-ServiceReady { $script:calls.Add('ready') }
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $database) | Out-Null
    [IO.File]::WriteAllText($database, 'existing connection data')
    Install-ManagedService $python 0 $database
    Assert ($script:calls[0] -eq 'stop') 'Stop existing service before changing configuration'
    Assert (!($script:calls -match ' refresh$')) 'Do not use unsupported WinSW 2 refresh'
    Assert (!($script:calls -match ' install$')) 'Do not reinstall or reset the Log On account on rerun'
    Assert ([bool]($script:calls -match 'sc.exe config MfiDataAdapter start= delayed-auto')) 'Enforce boot startup'
    Assert ([bool]($script:calls -match 'sc.exe failure MfiDataAdapter')) 'Enforce SCM crash recovery'
    Assert ([bool]($script:calls -match 'Saved watch directory /grant .*\(RX,W\)')) 'Grant saved Local Files folders read/write access'
    Assert ($script:calls[$script:calls.Count - 1] -eq 'ready') 'Verify UI/API after starting'
    Assert ((Get-Content -LiteralPath $database -Raw) -eq 'existing connection data') 'Preserve existing database'

    $script:fakeService = $null
    Remove-Item -LiteralPath $serviceExe -Force
    $script:downloadHash = 'incorrect checksum'
    $script:calls.Clear()
    Assert-Throws { Install-ManagedService $python 0 $database } 'checksum mismatch'
    Assert (!($script:calls -match ' install$')) 'Reject incorrect download before registration'
    Assert (!($script:calls -contains 'start')) 'Never start an unverified wrapper'
    Assert (!(Test-Path -LiteralPath ($serviceExe + '.download'))) 'Remove invalid download'
    $script:downloadHash = $wrapperHash
    $script:calls.Clear()
    Install-ManagedService $python 0 $database
    Assert ($script:calls -contains 'download') 'Download and verify missing wrapper'
    Assert ([bool]($script:calls -match ' install$')) 'Register first installation'
    Assert (!($script:calls -contains 'stop')) 'Do not stop nonexistent service'
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    $listener.Start()
    try {
        $script:calls.Clear()
        Assert-Throws { Install-ManagedService $python $listener.LocalEndpoint.Port $database } 'is occupied'
        Assert ($script:calls.Count -eq 0) 'Port conflicts must fail before installation'
    } finally { $listener.Stop() }

    $script:fakeService = [pscustomobject]@{PathName=$serviceExe; StartMode='Auto'}
    Invoke-ServiceAction 'service-remove'
    Assert ([bool]($script:calls -match ' uninstall$')) 'Remove via SCM wrapper'
    Assert ((Get-Content -LiteralPath $database -Raw) -eq 'existing connection data') 'Removal must retain data'

    # Check readiness failures and both HTTP checks independently.
    Set-Item Function:Test-ServiceReady $readiness
    Write-ServiceConfig $python 3011 $database
    function Get-Service { param($Name) return [pscustomobject]@{Status=$script:status} }
    function Invoke-WebRequest { param($Uri, [switch]$UseBasicParsing, $TimeoutSec) return [pscustomobject]@{StatusCode=200; Content='<html>App</html>'} }
    function Invoke-RestMethod { param($Uri, $TimeoutSec) return [pscustomobject]@{status=$script:health; active_connections=1; streaming_connections=0} }
    $script:status = 'Stopped'
    Assert-Throws { Test-ServiceReady 0 } 'not running'
    $script:status = 'Running'
    $script:health = 'unhealthy'
    Assert-Throws { Test-ServiceReady 0 } 'readiness checks failed'
    $script:health = 'healthy'
    Test-ServiceReady 0
    $script:fakeService.StartMode = 'Manual'
    Assert-Throws { Test-ServiceReady 0 } 'not set to automatic'
    Write-Host 'All Windows service orchestration checks passed.'
} finally {
    Remove-Item -LiteralPath $temporary -Recurse -Force -ErrorAction SilentlyContinue
}
