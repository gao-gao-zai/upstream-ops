[CmdletBinding()]
param(
    [ValidateRange(0, 65535)]
    [int]$ProxyPort = 0,

    [string]$ImageTag = "local",

    [switch]$NoBuild,

    [switch]$NoVerify,

    [ValidateRange(15, 600)]
    [int]$HealthTimeoutSeconds = 120
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$image = "ghcr.io/bejix/upstream-ops:$ImageTag"
$previousImageTag = $env:IMAGE_TAG

try {
    Push-Location $repoRoot

    if (-not $NoBuild) {
        if (-not (Test-Path -LiteralPath (Join-Path $repoRoot 'host-dist/linux/amd64/upstream-ops'))) {
            throw 'Missing host artifact. Build on SSH tyy2 with scripts/build-host.ps1 and copy host-dist back before packaging.'
        }
        $buildArgs = @("build", "-t", $image)
        if ($ProxyPort -gt 0) {
            $proxyUrl = "http://host.docker.internal:$ProxyPort"
            $buildArgs += @(
                "--build-arg", "HTTP_PROXY=$proxyUrl",
                "--build-arg", "HTTPS_PROXY=$proxyUrl"
            )
        }
        $buildArgs += "."

        $startedAt = Get-Date
        & docker @buildArgs
        if ($LASTEXITCODE -ne 0) {
            throw "Docker image build failed."
        }
        $elapsed = [math]::Round(((Get-Date) - $startedAt).TotalSeconds, 1)
        Write-Host "Built $image in ${elapsed}s."
    }

    $env:IMAGE_TAG = $ImageTag
    & docker compose up -d --force-recreate --no-deps app
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose deployment failed."
    }

    $containerID = (& docker compose ps -q app).Trim()
    if (-not $containerID) {
        throw "Docker Compose did not return an app container."
    }

    $deadline = (Get-Date).AddSeconds($HealthTimeoutSeconds)
    do {
        Start-Sleep -Seconds 2
        $health = (& docker inspect $containerID --format "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}").Trim()
        Write-Host "Container health: $health"
    } while ($health -notin @("healthy", "running") -and (Get-Date) -lt $deadline)

    if ($health -notin @("healthy", "running")) {
        & docker logs --tail 100 $containerID
        throw "Container did not become healthy within $HealthTimeoutSeconds seconds."
    }

    if (-not $NoVerify) {
        $published = (& docker compose port app 8418).Trim()
        if (-not $published) {
            throw "Application port 8418 is not published."
        }
        $separator = $published.LastIndexOf(":")
        $hostName = $published.Substring(0, $separator).Trim("[", "]")
        $hostPort = $published.Substring($separator + 1)
        $healthUrl = "http://${hostName}:${hostPort}/healthz"
        $response = Invoke-RestMethod -Uri $healthUrl -TimeoutSec 15
        if ($response.status -ne "ok") {
            throw "Unexpected health response from $healthUrl."
        }
        Write-Host "Application ready: http://${hostName}:${hostPort}"
    }

    $imageID = (& docker inspect $containerID --format "{{.Image}}").Trim()
    Write-Host "Container image: $imageID"
}
finally {
    if ($null -eq $previousImageTag) {
        Remove-Item Env:IMAGE_TAG -ErrorAction SilentlyContinue
    }
    else {
        $env:IMAGE_TAG = $previousImageTag
    }
    Pop-Location
}
