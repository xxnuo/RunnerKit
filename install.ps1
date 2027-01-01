$ErrorActionPreference = 'Stop'

$Repo = if ($env:RUNNERKIT_REPO) { $env:RUNNERKIT_REPO } else { 'xxnuo/RunnerKit' }
$InstallDir = if ($env:RUNNERKIT_BIN_DIR) { $env:RUNNERKIT_BIN_DIR } else { 'C:\RunnerKit\bin' }
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null

# Detect native architecture even when running inside 32-bit/WOW64 PowerShell.
$NativeArch = if ($env:PROCESSOR_ARCHITEW6432) { $env:PROCESSOR_ARCHITEW6432 } else { $env:PROCESSOR_ARCHITECTURE }
$Arch = if ($NativeArch -eq 'ARM64') { 'arm64' } else { 'amd64' }
$Dest = Join-Path $InstallDir 'runnerkit.exe'
$TmpDest = Join-Path $InstallDir (".runnerkit.tmp.$PID.exe")

try {
  $IsRunnerKitRepo = (Test-Path 'Cargo.toml') -and (Select-String -Path 'Cargo.toml' -Pattern 'name\s*=\s*"runnerkit"' -Quiet)
  if ($IsRunnerKitRepo -and (Get-Command cargo -ErrorAction SilentlyContinue)) {
    Write-Output "Building runnerkit.exe from source..."
    $TargetDir = if ($env:CARGO_TARGET_DIR) { $env:CARGO_TARGET_DIR } else { 'target' }
    cargo build --release
    Copy-Item -Force (Join-Path $TargetDir 'release\runnerkit.exe') $TmpDest
  } else {
    $Asset = "runnerkit-windows-$Arch.exe"
    if ($env:RUNNERKIT_VERSION) {
      $Url = "https://github.com/$Repo/releases/download/$($env:RUNNERKIT_VERSION)/$Asset"
    } else {
      $Url = "https://github.com/$Repo/releases/latest/download/$Asset"
    }
    Write-Output "Downloading $Url..."
    curl.exe -4 -fsSL $Url -o $TmpDest
  }
  Move-Item -Force $TmpDest $Dest
} finally {
  if (Test-Path $TmpDest) {
    Remove-Item -Force -ErrorAction SilentlyContinue $TmpDest
  }
}

$UserPath = [Environment]::GetEnvironmentVariable('Path', 'User')
if ($UserPath -notlike "*$InstallDir*") {
  [Environment]::SetEnvironmentVariable('Path', "$InstallDir;$UserPath", 'User')
}
Write-Output "Installed: $Dest"
