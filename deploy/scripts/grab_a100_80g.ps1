param(
    [string]$SessionName = "a100-80g",
    [int]$IntervalSeconds = 120,
    [int]$AttemptTimeoutSeconds = 40,
    [int]$MaxAttempts = 0
)

$ErrorActionPreference = "Continue"

$ProbePy = Join-Path $env:TEMP "colab_probe_vram.py"
@'
import subprocess
out = subprocess.check_output(
    ["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader"],
    text=True,
).strip()
print("GPU:", out)
'@ | Set-Content -Path $ProbePy -Encoding UTF8

function Attach-OrphanIfNeeded([string]$SessionsText, [string]$TargetName) {
    if ($SessionsText -match '\[\?\]\s+(\S+)\s+\|') {
        $endpoint = $Matches[1]
        Write-Host "[INFO] Detected orphaned assignment $endpoint, registering as '$TargetName'..." -ForegroundColor Yellow
        $sessionsFile = Join-Path $env:USERPROFILE ".config\colab-cli\sessions.json"
        $data = @{}
        if (Test-Path $sessionsFile) {
            try {
                $rawObj = Get-Content $sessionsFile -Raw | ConvertFrom-Json
                if ($null -ne $rawObj) {
                    foreach ($prop in $rawObj.PSObject.Properties) {
                        $data[$prop.Name] = $prop.Value
                    }
                }
            } catch { $data = @{} }
        }
        $data[$TargetName] = @{
            name = $TargetName
            token = ""
            url = ""
            endpoint = $endpoint
            token_expires_at = $null
            variant = "GPU"
            accelerator = "A100"
            machine_shape = "STANDARD"
            kernel_id = $null
            session_id = $null
            last_execution = $null
            running = $null
        }
        $data | ConvertTo-Json -Depth 5 | Set-Content -Path $sessionsFile -Encoding UTF8
        return $true
    }
    return $false
}

Write-Host "=== Colab 80GB A100 Grabber Started ===" -ForegroundColor Cyan
Write-Host "Session: $SessionName | Timeout: ${AttemptTimeoutSeconds}s | Interval: ${IntervalSeconds}s | MaxAttempts: $MaxAttempts (0=unlimited)"
Write-Host "Press Ctrl+C to stop at any time.`n"

$attempt = 0
while ($true) {
    $attempt++
    if ($MaxAttempts -gt 0 -and $attempt -gt $MaxAttempts) {
        Write-Host "[DONE] Reached MaxAttempts=$MaxAttempts without 80GB A100." -ForegroundColor Yellow
        exit 1
    }

    $ts = Get-Date -Format "HH:mm:ss"
    $existing = (colab sessions 2>&1 | Out-String)
    if ($existing -notmatch "No active sessions found") {
        Write-Host "[$ts] Active session already exists:`n$existing" -ForegroundColor Yellow
        Attach-OrphanIfNeeded $existing $SessionName | Out-Null
    } else {
        Write-Host "[$ts] Attempt #$attempt : requesting High-RAM A100 (--high-mem)..."
        $outLog = Join-Path $env:TEMP "colab_grab_out.log"
        $errLog = Join-Path $env:TEMP "colab_grab_err.log"
        $proc = Start-Process -FilePath "colab" `
            -ArgumentList @("new", "--session", $SessionName, "--gpu", "A100", "--high-mem") `
            -NoNewWindow -PassThru `
            -RedirectStandardOutput $outLog -RedirectStandardError $errLog

        $finished = $proc.WaitForExit($AttemptTimeoutSeconds * 1000)
        if (-not $finished) {
            try { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue } catch {}
            Start-Sleep -Seconds 2
        }
    }

    # Always check server-side assignments to catch last-millisecond allocations or verify success
    $sessAfter = (colab sessions 2>&1 | Out-String)
    if ($sessAfter -match "No active sessions found") {
        Write-Host "[$ts] No 80GB A100 available (503/unavailable). Sleeping ${IntervalSeconds}s..." -ForegroundColor DarkGray
        Start-Sleep -Seconds $IntervalSeconds
        continue
    }

    Attach-OrphanIfNeeded $sessAfter $SessionName | Out-Null

    Write-Host "[$ts] Session allocated! Probing GPU VRAM..." -ForegroundColor Green
    $probeOut = (colab exec --session $SessionName --timeout 60 --file $ProbePy 2>&1 | Out-String)
    Write-Host $probeOut

    if ($probeOut -match '(\d+)\s*MiB') {
        $vramMiB = [int]$Matches[1]
        if ($vramMiB -ge 70000) {
            Write-Host "`n[SUCCESS] 80GB A100 acquired ($vramMiB MiB)!" -ForegroundColor Green
            colab status
            colab usage
            1..3 | ForEach-Object { [console]::beep(1000, 350); Start-Sleep -Milliseconds 150 }
            exit 0
        } else {
            Write-Host "[WARN] Allocated ${vramMiB} MiB (<70GB, not 80GB). Stopping immediately to save units..." -ForegroundColor Yellow
            colab stop --session $SessionName
            Start-Sleep -Seconds $IntervalSeconds
            continue
        }
    } else {
        Write-Host "[WARN] Could not parse VRAM from probe output. Stopping '$SessionName' for safety." -ForegroundColor Red
        colab stop --session $SessionName
        Start-Sleep -Seconds $IntervalSeconds
    }
}
