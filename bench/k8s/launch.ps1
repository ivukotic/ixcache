#Requires -Version 7
# Starts one ixbench Job: launch.ps1 coldhot|warm|stress|webdav [start-delay-seconds]
#
# PowerShell port of launch.sh. Fills in the run label (also the Job name
# suffix), a fresh random seed (used by cold selections, so each run reads new
# files) and, for stress, a common start time far enough ahead for every pod to
# be scheduled and pull the image.
param(
    [Parameter(Mandatory, Position = 0)]
    [ValidateSet('coldhot', 'warm', 'stress', 'webdav')]
    [string]$Kind,

    [Parameter(Position = 1)]
    [int]$Delay = 180
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

$tmpl = Join-Path $PSScriptRoot "$Kind.yaml"
if (-not (Test-Path $tmpl)) { throw "no $tmpl" }
$text = Get-Content -Raw $tmpl
if ($text.Contains('CHANGE-ME')) { throw "set ENDPOINTS in $tmpl first" }

$run = [DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss')
$start = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds() + $Delay
$seed = Get-Random -Minimum 0 -Maximum 1073741824

$text.Replace('__RUN__', $run).Replace('__START_AT__', "$start").Replace('__SEED__', "$seed") |
    kubectl create -f -

$job = "ixbench-$Kind-$run"
Write-Host
Write-Host "job:      $job"
if ($Kind -eq 'stress') {
    $local = [DateTimeOffset]::FromUnixTimeSeconds($start).LocalDateTime
    Write-Host "starts:   $local ($start epoch)"
}
Write-Host "follow:   kubectl -n ixcache logs -f -l job-name=$job --prefix --max-log-requests=100"
if ($Kind -eq 'webdav') { # prints its own summary
    Write-Host "results:  kubectl -n ixcache logs -c ixbench job/$job"
} else {
    Write-Host "results:  $(Join-Path $PSScriptRoot 'collect.ps1') $job"
}
