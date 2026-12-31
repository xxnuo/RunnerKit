.PHONY: test build build-linux build-windows build-macos build-all clean

BINARY := runnerkit
DIST := dist
CARGO_TARGET_DIR ?= target
export CARGO_TARGET_DIR

test:
	cargo test

build:
	cargo build --release
	@mkdir -p $(DIST)
	cp $(CARGO_TARGET_DIR)/release/$(BINARY) $(DIST)/$(BINARY)

build-linux:
	@mkdir -p $(DIST)
	cargo zigbuild --release --target x86_64-unknown-linux-gnu.2.17
	cp $(CARGO_TARGET_DIR)/x86_64-unknown-linux-gnu/release/$(BINARY) $(DIST)/$(BINARY)-linux-amd64
	cargo zigbuild --release --target aarch64-unknown-linux-gnu.2.17
	cp $(CARGO_TARGET_DIR)/aarch64-unknown-linux-gnu/release/$(BINARY) $(DIST)/$(BINARY)-linux-arm64

build-windows:
	@mkdir -p $(DIST)
	cargo zigbuild --release --target x86_64-pc-windows-gnu
	cp $(CARGO_TARGET_DIR)/x86_64-pc-windows-gnu/release/$(BINARY).exe $(DIST)/$(BINARY)-windows-amd64.exe
	cargo zigbuild --release --target aarch64-pc-windows-gnullvm
	cp $(CARGO_TARGET_DIR)/aarch64-pc-windows-gnullvm/release/$(BINARY).exe $(DIST)/$(BINARY)-windows-arm64.exe

build-macos:
	@mkdir -p $(DIST)
	cargo zigbuild --release --target aarch64-apple-darwin
	cp $(CARGO_TARGET_DIR)/aarch64-apple-darwin/release/$(BINARY) $(DIST)/$(BINARY)-darwin-arm64
	cargo zigbuild --release --target x86_64-apple-darwin
	cp $(CARGO_TARGET_DIR)/x86_64-apple-darwin/release/$(BINARY) $(DIST)/$(BINARY)-darwin-amd64

build-all: build-linux build-windows build-macos

clean:
	rm -rf $(DIST) $(CARGO_TARGET_DIR)
