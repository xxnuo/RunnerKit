$ErrorActionPreference = 'Stop'

$Repo = if ($env:RUNNERKIT_REPO) { $env:RUNNERKIT_REPO } else { 'xxnuo/RunnerKit' }
$InstallDir = if ($env:RUNNERKIT_BIN_DIR) { $env:RUNNERKIT_BIN_DIR } else { 'C:\RunnerKit\bin' }
New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null

$Arch = if ($env:PROCESSOR_ARCHITECTURE -eq 'ARM64') { 'arm64' } else { 'amd64' }
$Dest = Join-Path $InstallDir 'runnerkit.exe'

if ((Test-Path 'Cargo.toml') -and (Get-Command cargo -ErrorAction SilentlyContinue)) {
  Write-Output "Building runnerkit.exe from source..."
  cargo build --release
  Copy-Item -Force target\release\runnerkit.exe $Dest
} else {
  $Url = "https://github.com/$Repo/releases/latest/download/runnerkit-windows-$Arch.exe"
  Write-Output "Downloading $Url..."
  curl.exe -4 -fsSL $Url -o $Dest
}

$UserPath = [Environment]::GetEnvironmentVariable('Path', 'User')
if ($UserPath -notlike "*$InstallDir*") {
  [Environment]::SetEnvironmentVariable('Path', "$InstallDir;$UserPath", 'User')
}
Write-Output "Installed: $Dest"
