# Manual E2E Checklist

- [ ] Pair two real machines with `clipsync pair` on the host and `clipsync join <device-prefix> <code>` on the joiner.
- [ ] Try three wrong pairing codes and confirm the host aborts the pairing session.
- [ ] Copy text on machine A, paste on machine B, and confirm the text arrives.
- [ ] Copy text on machine B, paste on machine A, and confirm the text arrives.
- [ ] Run `clipsync status` after each copy/paste and confirm `enabled`, peer counts, `last sync`, and `error` fields are sensible.
- [ ] Close the MacBook lid for 1 minute, wake it, and confirm sync reconnects within 15 seconds.
- [ ] On GNOME Wayland, check `journalctl --user -u clipsyncd` and note whether clipboard fetch fires at announce time or paste time.
- [ ] Kill the daemon with `kill -9`, confirm the launchd/systemd unit restarts it, then run `clipsync status`.
- [ ] Confirm clipboard content is not written under the config/data directories.
- [ ] Confirm large text paste falls back to the local snapshot if the source daemon is killed before paste.
