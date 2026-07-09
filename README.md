# clip-sync

Pull-on-paste LAN clipboard sync for macOS and Linux.

## Quickstart

```bash
cargo build --release --workspace
install -m 0755 target/release/clipsyncd ~/.local/bin/clipsyncd
install -m 0755 target/release/clipsync ~/.local/bin/clipsync
clipsyncd
clipsync pair
clipsync devices
clipsync join <device-prefix> <code>
clipsync status
```

Install `packaging/clipsyncd.service` as a Linux systemd user unit or
`packaging/clipsyncd.plist` as a macOS LaunchAgent for autostart.
