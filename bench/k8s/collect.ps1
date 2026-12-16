#Requires -Version 7.4
# Saves the logs of every pod of an ixbench Job and prints the report:
#   collect.ps1 <job-name> [report options, e.g. --verify --per-endpoint --timeseries t.csv]
# --verify needs ES_URL (and credentials) in the environment.
#
# PowerShell port of collect.sh. Needs 7.4+ so that > writes kubectl's output
# byte for byte instead of re-encoding it.
param(
    [Parameter(Mandatory, Position = 0)]
    [string]$Job,

    [Parameter(Position = 1, ValueFromRemainingArguments)]
    [string[]]$ReportArgs = @()
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

$out = "$Job.log"
kubectl -n ixcache logs -l "job-name=$Job" -c ixbench --prefix --tail=-1 --max-log-requests=200 > $out
$n = (Select-String -Path $out -SimpleMatch 'IXBENCH ').Count
Write-Host "logs saved to $out ($n records)"

# Prefer the py launcher; skip the WindowsApps python stubs that open the Store.
$py = Get-Command py, python3, python -CommandType Application -ErrorAction SilentlyContinue |
    Where-Object Source -NotLike '*\WindowsApps\*' | Select-Object -First 1
if (-not $py) { throw 'no Python 3 found (py, python3 or python)' }
$pyArgs = if ($py.Name -like 'py*' -and $py.Name -notlike 'python*') { @('-3') } else { @() }

& $py.Source @pyArgs (Join-Path $PSScriptRoot '..' 'ixbench.py') report $out @ReportArgs
