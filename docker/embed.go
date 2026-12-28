package dockerassets

import _ "embed"

//go:embed linux-x64.Dockerfile
var LinuxX64Dockerfile string

//go:embed linux-arm64.Dockerfile
var LinuxARM64Dockerfile string

//go:embed entrypoint.sh
var EntrypointSh string
