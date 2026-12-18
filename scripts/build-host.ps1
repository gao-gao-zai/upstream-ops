#Requires -Version 7.0
[CmdletBinding()]
param(
    [ValidateSet('amd64', 'arm64')][string]$Architecture = 'amd64',
    [string]$BasePath = '/',
    [switch]$SkipFrontend
)
$ErrorActionPreference = 'Stop'
$root = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$saved = @{}
foreach ($name in @('GOOS', 'GOARCH', 'CGO_ENABLED', 'GOWORK', 'VITE_BASE')) {
    $saved[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
}
function Invoke-Checked {
    param([string]$Command, [string[]]$Arguments)
    & $Command @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Command failed with exit code $LASTEXITCODE" }
}
try {
    if (-not $SkipFrontend) {
        Push-Location (Join-Path $root 'frontend')
        try {
            $npm = if ($IsWindows) { 'npm.cmd' } else { 'npm' }
            Invoke-Checked $npm @('ci', '--no-audit', '--no-fund')
            $env:VITE_BASE = $BasePath
            Invoke-Checked $npm @('run', 'build')
        } finally { Pop-Location }
    }
    $dist = Join-Path $root 'frontend/dist'
    if (-not (Test-Path -LiteralPath (Join-Path $dist 'index.html'))) { throw 'Build the frontend first' }
    $embedded = [IO.Path]::GetFullPath((Join-Path $root 'web/dist'))
    if (-not $embedded.StartsWith($root + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) { throw 'Embedded directory outside repository' }
    [IO.Directory]::CreateDirectory($embedded) | Out-Null
    Get-ChildItem -LiteralPath $embedded -Force | Where-Object Name -ne '.gitkeep' | Remove-Item -Recurse -Force
    Copy-Item -Path (Join-Path $dist '*') -Destination $embedded -Recurse -Force
    $output = Join-Path $root "host-dist/linux/$Architecture"
    [IO.Directory]::CreateDirectory($output) | Out-Null
    $env:GOOS = 'linux'; $env:GOARCH = $Architecture; $env:CGO_ENABLED = '0'; $env:GOWORK = 'off'
    Push-Location $root
    try {
        Invoke-Checked 'go' @('build', '-trimpath', '-ldflags=-s -w', '-o', (Join-Path $output 'upstream-ops'), './cmd/server')
    } finally { Pop-Location }
    Write-Output "Host artifact ready: $output"
} finally {
    foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name, $saved[$name], 'Process') }
}
