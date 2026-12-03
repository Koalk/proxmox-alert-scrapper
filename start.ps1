<#
.SYNOPSIS
    Start, stop or move the Car Alert scraper container (Windows + Docker Desktop).

.DESCRIPTION
    Idempotent: safe to run any time. Starts Docker Desktop if the daemon is down,
    checks config.yaml exists, then `docker compose up -d --build`. The container
    schedules itself (02:00 Europe/London) and restarts with Docker.

.EXAMPLE
    .\start.ps1                              # build + start on this PC
    .\start.ps1 -NoBuild                     # just make sure it is up (used by the logon task)
    .\start.ps1 -InstallAutostart            # also: at logon, start Docker Desktop + the container
    .\start.ps1 -Stop                        # stop it (history is kept in the Docker volumes)
    .\start.ps1 -RemoveAutostart             # undo -InstallAutostart

    # MOVE to another PC over SSH (code + config.yaml + dedup database), e.g. MEDIACENTRE:
    .\start.ps1 -RemoteHost Dasan@192.168.194.148 -CopyData -InstallAutostart
    # Then this PC's copy is stopped automatically (two copies would both scrape and email).

.PARAMETER RemoteHost   user@host with OpenSSH + Docker Desktop (remote shell may be cmd.exe).
.PARAMETER RemoteDir    Where to put the project on the remote PC (default: C:\car-alert-scraper).
.PARAMETER CopyData     With -RemoteHost: also copy the SQLite DB volume so seen-listing history survives.
#>
param(
    [switch]$NoBuild,
    [switch]$Stop,
    [switch]$InstallAutostart,
    [switch]$RemoveAutostart,
    [string]$RemoteHost,
    [string]$RemoteDir = 'C:\car-alert-scraper',
    [switch]$CopyData
)

$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$TaskName = 'CarAlertScraper'
$Volume   = 'car-alert-scraper_car-data'   # compose project name is pinned in docker-compose.yml

function Wait-Docker {
    docker info *> $null
    if ($LASTEXITCODE -eq 0) { return }
    $exe = "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"
    if (-not (Test-Path $exe)) { throw "Docker daemon is down and Docker Desktop was not found at $exe" }
    Write-Host 'Starting Docker Desktop...'
    Start-Process $exe
    for ($i = 0; $i -lt 60; $i++) {
        Start-Sleep -Seconds 5
        docker info *> $null
        if ($LASTEXITCODE -eq 0) { return }
    }
    throw 'Docker daemon did not come up within 5 minutes.'
}

function Invoke-Checked([scriptblock]$Block, [string]$What) {
    & $Block
    if ($LASTEXITCODE -ne 0) { throw "$What failed (exit $LASTEXITCODE)" }
}

function Install-Autostart {
    $script = Join-Path $PSScriptRoot 'start.ps1'
    $action  = New-ScheduledTaskAction -Execute 'powershell.exe' `
        -Argument "-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$script`" -NoBuild"
    $trigger = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
    $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 30)
    Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger `
        -Settings $settings -Description 'Start Docker Desktop and the Car Alert scraper at logon' -Force | Out-Null
    Write-Host "Autostart task '$TaskName' registered (runs at logon of $env:USERNAME)."
}

# ── Stop / autostart removal ────────────────────────────────────────────────
if ($RemoveAutostart) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    Write-Host "Autostart task '$TaskName' removed."
    if (-not $Stop) { return }
}
if ($Stop) {
    Wait-Docker
    Invoke-Checked { docker compose down } 'docker compose down'
    Write-Host 'Stopped. History is kept in the car-data volume.'
    return
}

# ── Remote deploy (move to another PC) ──────────────────────────────────────
if ($RemoteHost) {
    if (-not (Test-Path config.yaml)) { throw 'config.yaml not found — nothing to deploy.' }
    $tar = Join-Path $env:TEMP 'car-alert-scraper.tar'
    Write-Host "Packing project -> $tar"
    Invoke-Checked {
        tar -cf $tar --exclude=__pycache__ Dockerfile docker-compose.yml .dockerignore .gitattributes `
            requirements.txt main.py healthcheck.py start.ps1 docker scraper assets config.yaml
    } 'tar'

    Write-Host "Copying to ${RemoteHost}:$RemoteDir"
    Invoke-Checked { ssh $RemoteHost "if not exist `"$RemoteDir`" mkdir `"$RemoteDir`"" } 'remote mkdir'
    Invoke-Checked { scp -q $tar "${RemoteHost}:car-alert-scraper.tar" } 'scp'
    Invoke-Checked {
        ssh $RemoteHost "tar -xf car-alert-scraper.tar -C `"$RemoteDir`" && del car-alert-scraper.tar"
    } 'remote extract'
    Remove-Item $tar -Force

    if ($CopyData) {
        Wait-Docker
        # Stop the source first so SQLite is quiescent, then stream the volume (cmd pipes raw bytes).
        Invoke-Checked { docker compose down } 'docker compose down'
        Write-Host 'Copying database volume...'
        Invoke-Checked {
            ssh $RemoteHost "docker volume create $Volume"
        } 'remote volume create'
        cmd /c "docker run --rm -v ${Volume}:/d alpine tar c -C /d . | ssh $RemoteHost docker run --rm -i -v ${Volume}:/d alpine tar x -C /d"
        if ($LASTEXITCODE -ne 0) { throw 'Database copy failed. Re-run, or restart locally with .\start.ps1' }
    }

    Write-Host 'Building and starting on the remote PC...'
    $flags = if ($InstallAutostart) { '-InstallAutostart' } else { '' }
    Invoke-Checked {
        ssh $RemoteHost "cd /d `"$RemoteDir`" && powershell -NoProfile -ExecutionPolicy Bypass -File start.ps1 $flags"
    } 'remote start'

    if (-not $CopyData) {
        Write-Host 'NOTE: database history was NOT copied (-CopyData). The remote copy starts with an empty DB.'
    }
    Write-Host "Done. If a copy is still running on THIS PC, stop it: .\start.ps1 -Stop"
    return
}

# ── Local start ─────────────────────────────────────────────────────────────
if (-not (Test-Path config.yaml)) {
    throw 'config.yaml not found. Copy config.yaml.example to config.yaml and fill in SMTP/addresses first.'
}
Wait-Docker
if ($NoBuild) { Invoke-Checked { docker compose up -d } 'docker compose up' }
else          { Invoke-Checked { docker compose up -d --build } 'docker compose up --build' }
if ($InstallAutostart) { Install-Autostart }

Start-Sleep -Seconds 3
docker compose ps
docker compose logs --tail 3
