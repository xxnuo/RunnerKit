package service

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/xxnuo/RunnerKit/internal/config"
)

func serviceID(name string) string {
	return "runnerkit-" + name
}

func launchdLabel(name string) string {
	return "com.runnerkit." + name
}

func windowsTaskName(name string) string {
	return "RunnerKit-" + name
}

func Install(binPath, home, name string) error {
	paths := config.PathsForRunner(home, name)
	if err := os.MkdirAll(paths.Root, 0o755); err != nil {
		return err
	}

	switch runtime.GOOS {
	case "linux":
		return installSystemd(binPath, home, name, paths)
	case "darwin":
		return installLaunchd(binPath, home, name, paths)
	case "windows":
		return installWindowsTask(binPath, home, name, paths)
	default:
		return fmt.Errorf("service installation not supported on %s", runtime.GOOS)
	}
}

func Start(name string) error {
	switch runtime.GOOS {
	case "linux":
		return runCmd("systemctl", "--user", "start", serviceID(name)+".service")
	case "darwin":
		plist, err := launchdPlistPath(name)
		if err != nil {
			return err
		}
		uid := strconv.Itoa(os.Getuid())
		_ = runCmd("launchctl", "bootout", "gui/"+uid+"/"+launchdLabel(name))
		return runCmd("launchctl", "bootstrap", "gui/"+uid, plist)
	case "windows":
		return runCmd("schtasks", "/Run", "/TN", windowsTaskName(name))
	default:
		return fmt.Errorf("unsupported OS %s", runtime.GOOS)
	}
}

func Stop(name string) error {
	switch runtime.GOOS {
	case "linux":
		return runCmd("systemctl", "--user", "stop", serviceID(name)+".service")
	case "darwin":
		uid := strconv.Itoa(os.Getuid())
		return runCmd("launchctl", "bootout", "gui/"+uid+"/"+launchdLabel(name))
	case "windows":
		_ = runCmd("schtasks", "/End", "/TN", windowsTaskName(name))
		ps := fmt.Sprintf(`Get-CimInstance Win32_Process -Filter "Name='runnerkit.exe'" | Where-Object { $_.CommandLine -match '\brun\b' -and $_.CommandLine -match '--name\s+%s(\s|$)' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }`, name)
		_ = runCmd("powershell", "-NoProfile", "-Command", ps)
		return nil
	default:
		return fmt.Errorf("unsupported OS %s", runtime.GOOS)
	}
}

func Uninstall(home, name string) error {
	switch runtime.GOOS {
	case "linux":
		unitName := serviceID(name) + ".service"
		_ = runCmd("systemctl", "--user", "disable", "--now", unitName)
		if unitPath, err := systemdUnitPath(name); err == nil {
			_ = os.Remove(unitPath)
		}
		_ = runCmd("systemctl", "--user", "daemon-reload")
		return nil
	case "darwin":
		uid := strconv.Itoa(os.Getuid())
		_ = runCmd("launchctl", "bootout", "gui/"+uid+"/"+launchdLabel(name))
		if plist, err := launchdPlistPath(name); err == nil {
			_ = os.Remove(plist)
		}
		return nil
	case "windows":
		_ = Stop(name)
		_ = runCmd("schtasks", "/Delete", "/TN", windowsTaskName(name), "/F")
		paths := config.PathsForRunner(home, name)
		_ = os.Remove(filepath.Join(paths.Root, "start-daemon.cmd"))
		return nil
	default:
		return nil
	}
}

func Status(name string) string {
	switch runtime.GOOS {
	case "linux":
		out, err := exec.Command("systemctl", "--user", "is-active", serviceID(name)+".service").Output()
		if err != nil {
			s := strings.TrimSpace(string(out))
			if s == "" {
				return "inactive"
			}
			return s
		}
		return strings.TrimSpace(string(out))
	case "darwin":
		uid := strconv.Itoa(os.Getuid())
		if err := exec.Command("launchctl", "print", "gui/"+uid+"/"+launchdLabel(name)).Run(); err == nil {
			return "loaded"
		}
		return "stopped"
	case "windows":
		out, err := exec.Command("schtasks", "/Query", "/TN", windowsTaskName(name), "/FO", "LIST").Output()
		if err != nil {
			return "not-installed"
		}
		for _, line := range strings.Split(string(out), "\n") {
			if strings.Contains(line, "Status:") || strings.Contains(line, "状态:") {
				parts := strings.SplitN(line, ":", 2)
				if len(parts) == 2 {
					return strings.TrimSpace(parts[1])
				}
			}
		}
		return "installed"
	default:
		return "unknown"
	}
}

func systemdUnitPath(name string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config", "systemd", "user", serviceID(name)+".service"), nil
}

func installSystemd(binPath, home, name string, paths config.RunnerPaths) error {
	unitPath, err := systemdUnitPath(name)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(unitPath), 0o755); err != nil {
		return err
	}
	content := fmt.Sprintf(`[Unit]
Description=RunnerKit Ephemeral GitHub Actions Dispatcher (%s)
After=network-online.target docker.service

[Service]
Type=simple
Environment=RUNNERKIT_HOME=%s
ExecStart=%s run --name %s
Restart=always
RestartSec=5
StandardOutput=append:%s
StandardError=append:%s

[Install]
WantedBy=default.target
`, name, home, binPath, name, paths.LogFile, paths.LogFile)

	if err := os.WriteFile(unitPath, []byte(content), 0o644); err != nil {
		return err
	}
	if err := runCmd("systemctl", "--user", "daemon-reload"); err != nil {
		return err
	}
	return runCmd("systemctl", "--user", "enable", "--now", serviceID(name)+".service")
}

func launchdPlistPath(name string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, "Library", "LaunchAgents", launchdLabel(name)+".plist"), nil
}

func installLaunchd(binPath, home, name string, paths config.RunnerPaths) error {
	plistPath, err := launchdPlistPath(name)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(plistPath), 0o755); err != nil {
		return err
	}
	userHome, _ := os.UserHomeDir()
	pathEnv := fmt.Sprintf("%s/.orbstack/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin", userHome)
	content := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>%s</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>RUNNERKIT_HOME</key>
    <string>%s</string>
    <key>PATH</key>
    <string>%s</string>
  </dict>
  <key>ProgramArguments</key>
  <array>
    <string>%s</string>
    <string>run</string>
    <string>--name</string>
    <string>%s</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>5</integer>
  <key>StandardOutPath</key>
  <string>%s</string>
  <key>StandardErrorPath</key>
  <string>%s</string>
</dict>
</plist>
`, launchdLabel(name), home, pathEnv, binPath, name, paths.LogFile, paths.LogFile)

	if err := os.WriteFile(plistPath, []byte(content), 0o644); err != nil {
		return err
	}
	return Start(name)
}

func installWindowsTask(binPath, home, name string, paths config.RunnerPaths) error {
	wrapper := filepath.Join(paths.Root, "start-daemon.cmd")
	cmdBody := fmt.Sprintf("@echo off\r\nset \"RUNNERKIT_HOME=%s\"\r\n\"%s\" run --name %s >> \"%s\" 2>&1\r\n",
		home, binPath, name, paths.LogFile)
	if err := os.WriteFile(wrapper, []byte(cmdBody), 0o644); err != nil {
		return err
	}
	taskName := windowsTaskName(name)
	_ = Stop(name)

	ps := fmt.Sprintf(`
$action = New-ScheduledTaskAction -Execute 'cmd.exe' -Argument '/c "%s"'
$trigger = New-ScheduledTaskTrigger -AtStartup
$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType S4U -RunLevel Highest
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -StartWhenAvailable
Register-ScheduledTask -TaskName '%s' -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
Start-ScheduledTask -TaskName '%s'
`, wrapper, taskName, taskName)

	return runCmd("powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", ps)
}

func runCmd(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s failed: %w (%s)", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}
