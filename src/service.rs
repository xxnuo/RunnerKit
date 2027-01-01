use crate::config::RuntimePaths;
use anyhow::{bail, Context, Result};
use std::path::Path;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::path::PathBuf;
use std::process::Command;

#[cfg(target_os = "linux")]
const SYSTEMD_UNIT: &str = "runnerkitd.service";
#[cfg(target_os = "macos")]
const LAUNCHD_LABEL: &str = "com.runnerkit.daemon";
#[cfg(target_os = "windows")]
const WINDOWS_TASK_NAME: &str = "RunnerKit-Daemon";

#[cfg(target_os = "macos")]
fn current_uid() -> String {
    Command::new("id")
        .arg("-u")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|_| "501".to_string())
}

pub fn install(bin_path: &Path, paths: &RuntimePaths) -> Result<()> {
    paths.ensure_dirs()?;
    if let Some(parent) = paths.daemon_log.parent() {
        std::fs::create_dir_all(parent)?;
    }

    #[cfg(target_os = "linux")]
    {
        install_systemd(bin_path, paths)
    }
    #[cfg(target_os = "macos")]
    {
        install_launchd(bin_path, paths)
    }
    #[cfg(target_os = "windows")]
    {
        install_windows_task(bin_path, paths)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = (bin_path, paths);
        bail!("service installation is not supported on this OS")
    }
}

pub fn start() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        run_cmd("systemctl", &["--user", "start", SYSTEMD_UNIT])
    }
    #[cfg(target_os = "macos")]
    {
        let plist = launchd_plist_path()?;
        let uid = current_uid();
        let _ = run_cmd(
            "launchctl",
            &["bootout", &format!("gui/{uid}/{LAUNCHD_LABEL}")],
        );
        run_cmd(
            "launchctl",
            &["bootstrap", &format!("gui/{uid}"), &plist.to_string_lossy()],
        )
    }
    #[cfg(target_os = "windows")]
    {
        run_cmd(
            "powershell",
            &[
                "-NoProfile",
                "-Command",
                &format!("Start-ScheduledTask -TaskName '{WINDOWS_TASK_NAME}'"),
            ],
        )
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        bail!("unsupported OS")
    }
}

pub fn stop() -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        run_cmd("systemctl", &["--user", "stop", SYSTEMD_UNIT])
    }
    #[cfg(target_os = "macos")]
    {
        let uid = current_uid();
        run_cmd(
            "launchctl",
            &["bootout", &format!("gui/{uid}/{LAUNCHD_LABEL}")],
        )
    }
    #[cfg(target_os = "windows")]
    {
        let _ = run_cmd("schtasks", &["/End", "/TN", WINDOWS_TASK_NAME]);
        let ps = r#"Get-CimInstance Win32_Process -Filter "Name='runnerkit.exe'" | Where-Object { $_.CommandLine -match '\bdaemon\b' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"#;
        let _ = run_cmd("powershell", &["-NoProfile", "-Command", ps]);
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        bail!("unsupported OS")
    }
}

pub fn uninstall(paths: &RuntimePaths) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        let _ = paths;
        let _ = run_cmd("systemctl", &["--user", "disable", "--now", SYSTEMD_UNIT]);
        if let Ok(unit_path) = systemd_unit_path() {
            let _ = std::fs::remove_file(unit_path);
        }
        let _ = run_cmd("systemctl", &["--user", "daemon-reload"]);
        Ok(())
    }
    #[cfg(target_os = "macos")]
    {
        let _ = paths;
        let uid = current_uid();
        let _ = run_cmd(
            "launchctl",
            &["bootout", &format!("gui/{uid}/{LAUNCHD_LABEL}")],
        );
        if let Ok(plist) = launchd_plist_path() {
            let _ = std::fs::remove_file(plist);
        }
        Ok(())
    }
    #[cfg(target_os = "windows")]
    {
        let _ = stop();
        let _ = run_cmd("schtasks", &["/Delete", "/TN", WINDOWS_TASK_NAME, "/F"]);
        let _ = std::fs::remove_file(paths.home.join("start-daemon.cmd"));
        Ok(())
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = paths;
        Ok(())
    }
}

pub fn status() -> String {
    #[cfg(target_os = "linux")]
    {
        match Command::new("systemctl")
            .args(["--user", "is-active", SYSTEMD_UNIT])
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
            .args(["print", &format!("gui/{uid}/{LAUNCHD_LABEL}")])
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
            "(Get-ScheduledTask -TaskName '{WINDOWS_TASK_NAME}' -ErrorAction SilentlyContinue).State"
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
        "unknown".to_string()
    }
}

#[cfg(target_os = "linux")]
fn systemd_unit_path() -> Result<PathBuf> {
    let home = dirs::home_dir().context("cannot determine home directory")?;
    Ok(home
        .join(".config")
        .join("systemd")
        .join("user")
        .join(SYSTEMD_UNIT))
}

pub fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            other => out.push(other),
        }
    }
    out
}

pub fn systemd_quote(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('"');
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' | '\r' => out.push(' '),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

pub fn render_systemd_unit(bin_path: &Path, paths: &RuntimePaths) -> String {
    let home_s = paths.home.display().to_string();
    let bin_s = bin_path.display().to_string();
    let cfg_s = paths.config_file.display().to_string();
    let log_s = paths.daemon_log.display().to_string();
    let env_file_s = paths.home.join("env").display().to_string();
    format!(
        "[Unit]\n\
Description=RunnerKit v2 Unified Daemon (OSKit Multi-Pool & L2 Actions Cache)\n\
After=network-online.target oskitd.service\n\
\n\
[Service]\n\
Type=simple\n\
Environment={env_home}\n\
EnvironmentFile=-{env_file}\n\
ExecStart={bin} daemon --config {cfg}\n\
Restart=always\n\
RestartSec=3\n\
TimeoutStopSec=60\n\
LimitNOFILE=65536\n\
StandardOutput=append:{log}\n\
StandardError=append:{log}\n\
\n\
[Install]\n\
WantedBy=default.target\n",
        env_home = systemd_quote(&format!("RUNNERKIT_HOME={home_s}")),
        env_file = env_file_s,
        bin = systemd_quote(&bin_s),
        cfg = systemd_quote(&cfg_s),
        log = log_s,
    )
}

pub fn render_launchd_plist(bin_path: &Path, paths: &RuntimePaths, path_env: &str) -> String {
    format!(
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
    <string>daemon</string>
    <string>--config</string>
    <string>{config}</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>3</integer>
  <key>ExitTimeOut</key>
  <integer>60</integer>
  <key>StandardOutPath</key>
  <string>{log}</string>
  <key>StandardErrorPath</key>
  <string>{log}</string>
</dict>
</plist>
"#,
        label = xml_escape("com.runnerkit.daemon"),
        home = xml_escape(&paths.home.display().to_string()),
        path_env = xml_escape(path_env),
        bin = xml_escape(&bin_path.display().to_string()),
        config = xml_escape(&paths.config_file.display().to_string()),
        log = xml_escape(&paths.daemon_log.display().to_string()),
    )
}

#[cfg(target_os = "linux")]
fn install_systemd(bin_path: &Path, paths: &RuntimePaths) -> Result<()> {
    let unit_path = systemd_unit_path()?;
    if let Some(parent) = unit_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let content = render_systemd_unit(bin_path, paths);
    std::fs::write(&unit_path, content)?;
    run_cmd("systemctl", &["--user", "daemon-reload"])?;
    run_cmd("systemctl", &["--user", "enable", "--now", SYSTEMD_UNIT])
}

#[cfg(target_os = "macos")]
fn launchd_plist_path() -> Result<PathBuf> {
    let home = dirs::home_dir().context("cannot determine home directory")?;
    Ok(home
        .join("Library")
        .join("LaunchAgents")
        .join(format!("{LAUNCHD_LABEL}.plist")))
}

#[cfg(target_os = "macos")]
fn install_launchd(bin_path: &Path, paths: &RuntimePaths) -> Result<()> {
    let plist_path = launchd_plist_path()?;
    if let Some(parent) = plist_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let user_home = dirs::home_dir().unwrap_or_default();
    let path_env = format!(
        "{}/.oskit/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
        user_home.display()
    );
    let content = render_launchd_plist(bin_path, paths, &path_env);
    std::fs::write(&plist_path, content)?;
    start()
}

#[cfg(target_os = "windows")]
fn install_windows_task(bin_path: &Path, paths: &RuntimePaths) -> Result<()> {
    let wrapper = paths.home.join("start-daemon.cmd");
    let cmd_body = format!(
        "@echo off\r\nset \"RUNNERKIT_HOME={}\"\r\n\"{}\" daemon --config \"{}\" >> \"{}\" 2>&1\r\n",
        paths.home.display(),
        bin_path.display(),
        paths.config_file.display(),
        paths.daemon_log.display()
    );
    std::fs::write(&wrapper, cmd_body)?;
    let _ = stop();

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
        task_name = WINDOWS_TASK_NAME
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn systemd_unit_quotes_paths_and_sets_stop_timeout() {
        let home = PathBuf::from("/opt/my runner/home");
        let paths = RuntimePaths::from_home(&home, None);
        let bin = PathBuf::from("/opt/my runner/bin/runnerkit");
        let unit = render_systemd_unit(&bin, &paths);
        assert!(unit.contains("ExecStart=\"/opt/my runner/bin/runnerkit\" daemon --config \"/opt/my runner/home/config.toml\""));
        assert!(unit.contains("TimeoutStopSec=60"));
        assert!(unit.contains("LimitNOFILE=65536"));
        assert!(unit.contains("EnvironmentFile=-/opt/my runner/home/env"));
    }

    #[test]
    fn launchd_plist_xml_escapes_special_characters() {
        let home = PathBuf::from("/Users/a&b/<rk>");
        let paths = RuntimePaths::from_home(&home, None);
        let bin = PathBuf::from("/Users/a&b/bin/runnerkit");
        let plist = render_launchd_plist(&bin, &paths, "/usr/bin:/bin");
        assert!(plist.contains("/Users/a&amp;b/&lt;rk&gt;"));
        assert!(plist.contains("<key>ExitTimeOut</key>"));
        assert!(!plist.contains("<rk>"));
    }
}
