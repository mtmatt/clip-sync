# clip-sync

Pull-on-paste LAN clipboard sync for macOS and Linux.

## Quickstart

```bash
cargo build --release --workspace
sudo install -m 0755 target/release/clipsyncd /usr/local/bin/clipsyncd
sudo install -m 0755 target/release/clipsync /usr/local/bin/clipsync
clipsyncd
clipsync pair
clipsync devices
clipsync join <device-prefix> <code>
clipsync status
```

Install `packaging/clipsyncd.service` as a Linux systemd user unit or
`packaging/clipsyncd.plist` as a macOS LaunchAgent for autostart.

On macOS, `clipsyncd` self-spawns one private AppKit pasteboard helper so that
paste callbacks run on a process main thread. Service managers should launch
only the parent daemon; it starts, monitors, and restarts the helper itself.
