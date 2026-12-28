use crate::config::RunnerPaths;
use anyhow::{bail, Context, Result};
use std::path::Path;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::path::PathBuf;
use std::process::Command;

#[cfg(target_os = "linux")]
fn service_id(name: &str) -> String {
    format!("runnerkit-{name}")
}

#[cfg(target_os = "macos")]
fn launchd_label(name: &str) -> String {
    format!("com.runnerkit.{name}")
}

#[cfg(target_os = "windows")]
fn windows_task_name(name: &str) -> String {
    format!("RunnerKit-{name}")
}

#[cfg(target_os = "macos")]
fn current_uid() -> String {
    Command::new("id")
        .arg("-u")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|_| "501".to_string())
}

pub fn install(bin_path: &Path, home: &Path, name: &str) -> Result<()> {
    let paths = RunnerPaths::for_runner(home, name);
    std::fs::create_dir_all(&paths.root)?;

    #[cfg(target_os = "linux")]
    {
        install_systemd(bin_path, home, name, &paths)
    }
    #[cfg(target_os = "macos")]
    {
        install_launchd(bin_path, home, name, &paths)
    }
    #[cfg(target_os = "windows")]
    {
        install_windows_task(bin_path, home, name, &paths)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = (bin_path, home, name, paths);
        bail!("service installation is not supported on this OS")
    }
}

pub fn start(name: &str) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        run_cmd("systemctl", &["--user", "start", &format!("{}.service", service_id(name))])
    }
    #[cfg(target_os = "macos")]
    {
        let plist = launchd_plist_path(name)?;
        let uid = current_uid();
        let _ = run_cmd("launchctl", &["bootout", &format!("gui/{uid}/{}", launchd_label(name))]);
        run_cmd("launchctl", &["bootstrap", &format!("gui/{uid}"), &plist.to_string_lossy()])
    }
    #[cfg(target_os = "windows")]
    {
        run_cmd(
            "powershell",
            &[
                "-NoProfile",
                "-Command",
                &format!("Start-ScheduledTask -TaskName '{}'", windows_task_name(name)),
            ],
        )
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = name;
        bail!("unsupported OS")
    }
}

pub fn stop(name: &str) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        run_cmd("systemctl", &["--user", "stop", &format!("{}.service", service_id(name))])
    }
    #[cfg(target_os = "macos")]
    {
        let uid = current_uid();
        run_cmd("launchctl", &["bootout", &format!("gui/{uid}/{}", launchd_label(name))])
    }
    #[cfg(target_os = "windows")]
    {
        let _ = run_cmd("schtasks", &["/End", "/TN", &windows_task_name(name)]);
        let ps = format!(
            r#"Get-CimInstance Win32_Process -Filter "Name='runnerkit.exe'" | Where-Object {{ $_.CommandLine -match '\brun\b' -and $_.CommandLine -match '--name\s+{name}(\s|$)' }} | ForEach-Object {{ Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }}"#
        );
        let _ = run_cmd("powershell", &["-NoProfile", "-Command", &ps]);
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = name;
        bail!("unsupported OS")
    }
}

pub fn uninstall(home: &Path, name: &str) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        let _ = home;
        let unit_name = format!("{}.service", service_id(name));
        let _ = run_cmd("systemctl", &["--user", "disable", "--now", &unit_name]);
        if let Ok(unit_path) = systemd_unit_path(name) {
            let _ = std::fs::remove_file(unit_path);
        }
        let _ = run_cmd("systemctl", &["--user", "daemon-reload"]);
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        let _ = home;
        let uid = current_uid();
        let _ = run_cmd("launchctl", &["bootout", &format!("gui/{uid}/{}", launchd_label(name))]);
        if let Ok(plist) = launchd_plist_path(name) {
            let _ = std::fs::remove_file(plist);
        }
        Ok(())
    }
    #[cfg(target_os = "windows")]
    {
        let _ = stop(name);
        let _ = run_cmd("schtasks", &["/Delete", "/TN", &windows_task_name(name), "/F"]);
        let paths = RunnerPaths::for_runner(home, name);
        let _ = std::fs::remove_file(paths.root.join("start-daemon.cmd"));
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = (home, name);
        Ok(())
    }
}

pub fn status(name: &str) -> String {
    #[cfg(target_os = "linux")]
    {
        match Command::new("systemctl")
            .args(["--user", "is-active", &format!("{}.service", service_id(name))])
            .output()
        {
            Ok(out) => {
                let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if s.is_empty() {
                    "inactive".to_string()
                } else {
                    s
                }
            }
            Err(_) => "unknown".to_string(),
        }
    }
    #[cfg(target_os = "macos")]
    {
        let uid = current_uid();
        let ok = Command::new("launchctl")
            .args(["print", &format!("gui/{uid}/{}", launchd_label(name))])
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false);
        if ok {
            "loaded".to_string()
        } else {
            "stopped".to_string()
        }
    }
    #[cfg(target_os = "windows")]
    {
        let ps = format!(
            "(Get-ScheduledTask -TaskName '{}' -ErrorAction SilentlyContinue).State",
            windows_task_name(name)
        );
        match Command::new("powershell")
            .args(["-NoProfile", "-Command", &ps])
            .output()
        {
            Ok(out) if out.status.success() => {
                let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if s.is_empty() {
                    "not-installed".to_string()
                } else {
                    s
                }
            }
            _ => "not-installed".to_string(),
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = name;
        "unknown".to_string()
    }
}

#[cfg(target_os = "linux")]
fn systemd_unit_path(name: &str) -> Result<PathBuf> {
    let home = dirs::home_dir().context("cannot determine home directory")?;
    Ok(home
        .join(".config")
        .join("systemd")
        .join("user")
        .join(format!("{}.service", service_id(name))))
}

#[cfg(target_os = "linux")]
fn install_systemd(bin_path: &Path, home: &Path, name: &str, paths: &RunnerPaths) -> Result<()> {
    let unit_path = systemd_unit_path(name)?;
    if let Some(parent) = unit_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let content = format!(
        "[Unit]\n\
Description=RunnerKit Ephemeral GitHub Actions Dispatcher ({name})\n\
After=network-online.target docker.service\n\
\n\
[Service]\n\
Type=simple\n\
Environment=RUNNERKIT_HOME={}\n\
ExecStart={} run --name {name}\n\
Restart=always\n\
RestartSec=5\n\
StandardOutput=append:{}\n\
StandardError=append:{}\n\
\n\
[Install]\n\
WantedBy=default.target\n",
        home.display(),
        bin_path.display(),
        paths.log_file.display(),
        paths.log_file.display()
    );
    std::fs::write(&unit_path, content)?;
    run_cmd("systemctl", &["--user", "daemon-reload"])?;
    run_cmd(
        "systemctl",
        &["--user", "enable", "--now", &format!("{}.service", service_id(name))],
    )
}

#[cfg(target_os = "macos")]
fn launchd_plist_path(name: &str) -> Result<PathBuf> {
    let home = dirs::home_dir().context("cannot determine home directory")?;
    Ok(home
        .join("Library")
        .join("LaunchAgents")
        .join(format!("{}.plist", launchd_label(name))))
}

#[cfg(target_os = "macos")]
fn install_launchd(bin_path: &Path, home: &Path, name: &str, paths: &RunnerPaths) -> Result<()> {
    let plist_path = launchd_plist_path(name)?;
    if let Some(parent) = plist_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let user_home = dirs::home_dir().unwrap_or_default();
    let path_env = format!(
        "{}/.orbstack/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
        user_home.display()
    );
    let content = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>{label}</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>RUNNERKIT_HOME</key>
    <string>{home}</string>
    <key>PATH</key>
    <string>{path_env}</string>
  </dict>
  <key>ProgramArguments</key>
  <array>
    <string>{bin}</string>
    <string>run</string>
    <string>--name</string>
    <string>{name}</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>5</integer>
  <key>StandardOutPath</key>
  <string>{log}</string>
  <key>StandardErrorPath</key>
  <string>{log}</string>
</dict>
</plist>
"#,
        label = launchd_label(name),
        home = home.display(),
        path_env = path_env,
        bin = bin_path.display(),
        name = name,
        log = paths.log_file.display()
    );
    std::fs::write(&plist_path, content)?;
    start(name)
}

#[cfg(target_os = "windows")]
fn install_windows_task(bin_path: &Path, home: &Path, name: &str, paths: &RunnerPaths) -> Result<()> {
    let wrapper = paths.root.join("start-daemon.cmd");
    let cmd_body = format!(
        "@echo off\r\nset \"RUNNERKIT_HOME={}\"\r\n\"{}\" run --name {name} >> \"{}\" 2>&1\r\n",
        home.display(),
        bin_path.display(),
        paths.log_file.display()
    );
    std::fs::write(&wrapper, cmd_body)?;
    let task_name = windows_task_name(name);
    let _ = stop(name);

    let ps = format!(
        r#"
$action = New-ScheduledTaskAction -Execute 'cmd.exe' -Argument '/c "{wrapper}"'
$trigger = New-ScheduledTaskTrigger -AtStartup
$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType S4U -RunLevel Highest
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -StartWhenAvailable
Register-ScheduledTask -TaskName '{task_name}' -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
Start-ScheduledTask -TaskName '{task_name}'
"#,
        wrapper = wrapper.display(),
        task_name = task_name
    );
    run_cmd(
        "powershell",
        &["-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", &ps],
    )
}

fn run_cmd(prog: &str, args: &[&str]) -> Result<()> {
    let out = Command::new(prog)
        .args(args)
        .output()
        .with_context(|| format!("failed to execute {prog}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        bail!(
            "{prog} {} failed ({}): {} {}",
            args.join(" "),
            out.status,
            stdout.trim(),
            stderr.trim()
        );
    }
    Ok(())
}
