//! LAN peer discovery over mDNS (RFC 6762/6763), via the `mdns-sd` crate.
//!
//! Each running daemon registers its own `_clipsync._tcp.local.` service
//! (carrying its device id and pairing-mode flag as TXT records) and browses
//! for the same service type to learn about other daemons on the LAN.
//!
//! ## Bridging `mdns-sd` events to a `tokio::sync::mpsc` channel
//!
//! `mdns-sd` runs its own background OS thread and hands out events via a
//! `flume::Receiver` (re-exported as `mdns_sd::Receiver`), which exposes a
//! blocking `recv()`. `Discovery::start` is a plain (non-async) function, so
//! rather than requiring the caller to already be inside a Tokio runtime
//! (which `tokio::spawn` would need), we bridge with a dedicated
//! `std::thread` that blocks on `browse_rx.recv()` and forwards mapped
//! events with `tokio::sync::mpsc::Sender::blocking_send`, which is
//! documented as safe to call from a plain OS thread outside of any runtime.
//! The thread exits on its own once the mdns browse channel closes or once
//! the caller drops the `DiscoveryEvent` receiver (`blocking_send` then
//! errors and the loop breaks).
//!
//! ## Address selection
//!
//! A resolved service may carry several addresses (e.g. a real LAN address
//! plus `127.0.0.1` once the loopback interface is enabled, see below). We
//! prefer IPv6-free, non-loopback IPv4 addresses, only falling back to a
//! loopback address if that is all that is available (as on a single host
//! with no other active network interface, e.g. some CI sandboxes). IPv4 is
//! preferred outright since clip-sync targets typical home/office LANs where
//! IPv4 is ubiquitous; IPv6 support can be added later if needed.
//!
//! ## Loopback interface
//!
//! `mdns-sd` disables the loopback interface by default, so two daemons on
//! the same host would never see each other's announcements. We always call
//! `enable_interface(IfKind::LoopbackV4)`, which only *adds* loopback to the
//! set of interfaces used (it does not disable any other interface), so
//! same-host discovery works (needed by our test, and handy for local dev)
//! without affecting normal multi-host LAN discovery.

use anyhow::{Context, Result};
use clipsync_proto::DeviceId;
use mdns_sd::{IfKind, ServiceDaemon, ServiceEvent, ServiceInfo};
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use tokio::sync::mpsc;

/// The mDNS service type clip-sync daemons advertise and browse for.
pub const SERVICE_TYPE: &str = "_clipsync._tcp.local.";

const TXT_KEY_ID: &str = "id";
const TXT_KEY_PAIRING: &str = "pairing";
const TXT_KEY_NAME: &str = "name";

/// A discovery event surfaced to the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscoveryEvent {
    /// A peer was found (or its advertisement changed) on the LAN.
    Found {
        device_id: DeviceId,
        name: String,
        addr: SocketAddr,
        pairing: bool,
    },
    /// A previously-found peer's advertisement was removed / expired.
    Lost { device_id: DeviceId },
}

/// Handle to this device's mDNS registration + browse session.
///
/// Dropping `Discovery` drops the daemon handle clone it holds; the
/// underlying `mdns-sd` background thread and bridge thread wind down on
/// their own once nothing references them anymore (see module docs).
pub struct Discovery {
    daemon: ServiceDaemon,
    device_id: DeviceId,
    device_name: String,
    port: u16,
    instance_label: String,
}

impl Discovery {
    /// Registers our own `_clipsync._tcp.local.` service (pairing mode off)
    /// and starts browsing for other instances of that service type.
    ///
    /// Returns a handle plus a channel of [`DiscoveryEvent`]s for peers found
    /// or lost. Our own advertisement is filtered out of that stream.
    pub fn start(
        device_id: DeviceId,
        device_name: &str,
        port: u16,
    ) -> Result<(Self, mpsc::Receiver<DiscoveryEvent>)> {
        let daemon = ServiceDaemon::new().context("failed to start mDNS daemon")?;

        // See module docs: same-host discovery (our test, and local dev)
        // requires the loopback interface, which mdns-sd disables by
        // default. This is additive and does not disable other interfaces.
        daemon
            .enable_interface(IfKind::LoopbackV4)
            .context("failed to enable loopback interface for mDNS")?;

        let instance_label = short_label(&device_id);

        let service_info =
            build_service_info(&instance_label, device_name, &device_id, port, false)?;
        daemon
            .register(service_info)
            .context("failed to register mDNS service")?;

        let browse_rx = daemon
            .browse(SERVICE_TYPE)
            .context("failed to start mDNS browse")?;

        let (event_tx, event_rx) = mpsc::channel(64);

        let own_device_id = device_id;
        std::thread::Builder::new()
            .name("clipsync-mdns-bridge".to_string())
            .spawn(move || bridge_loop(browse_rx, event_tx, own_device_id))
            .context("failed to spawn mDNS bridge thread")?;

        Ok((
            Discovery {
                daemon,
                device_id,
                device_name: device_name.to_string(),
                port,
                instance_label,
            },
            event_rx,
        ))
    }

    /// Re-registers our service with an updated `pairing` TXT value.
    ///
    /// `mdns-sd::ServiceDaemon::register` re-announces in place when called
    /// again with the same fullname, so no explicit `unregister` is needed.
    pub fn set_pairing_mode(&self, on: bool) -> Result<()> {
        let service_info = build_service_info(
            &self.instance_label,
            &self.device_name,
            &self.device_id,
            self.port,
            on,
        )?;
        self.daemon
            .register(service_info)
            .context("failed to re-register mDNS service for pairing mode change")?;
        Ok(())
    }
}

/// Runs on a dedicated OS thread for the lifetime of a `Discovery` browse
/// session; see module docs for why this isn't a `tokio::spawn` task.
fn bridge_loop(
    browse_rx: mdns_sd::Receiver<ServiceEvent>,
    event_tx: mpsc::Sender<DiscoveryEvent>,
    own_device_id: DeviceId,
) {
    // `ServiceRemoved` only carries the fullname, not the TXT records, so we
    // remember the device id we last associated with each fullname when it
    // was resolved.
    let mut seen: HashMap<String, DeviceId> = HashMap::new();

    while let Ok(event) = browse_rx.recv() {
        match event {
            ServiceEvent::ServiceResolved(info) => {
                let Some(discovered_id) = parse_device_id(&info) else {
                    continue;
                };
                if discovered_id == own_device_id {
                    continue; // filter out our own advertisement
                }
                let Some(addr) = first_socket_addr(&info) else {
                    continue;
                };
                let pairing = info
                    .get_property_val_str(TXT_KEY_PAIRING)
                    .map(|v| v == "1")
                    .unwrap_or(false);
                let name = info
                    .get_property_val_str(TXT_KEY_NAME)
                    .unwrap_or_else(|| info.get_hostname())
                    .to_string();

                seen.insert(info.get_fullname().to_string(), discovered_id);

                let ev = DiscoveryEvent::Found {
                    device_id: discovered_id,
                    name,
                    addr,
                    pairing,
                };
                if event_tx.blocking_send(ev).is_err() {
                    break; // receiver dropped
                }
            }
            ServiceEvent::ServiceRemoved(_service_type, fullname) => {
                if let Some(device_id) = seen.remove(&fullname) {
                    if event_tx
                        .blocking_send(DiscoveryEvent::Lost { device_id })
                        .is_err()
                    {
                        break;
                    }
                }
            }
            _ => {}
        }
    }
}

/// A short, DNS-label-safe, effectively-unique instance name derived from
/// the device id (first 8 of its 32 bytes, hex-encoded).
fn short_label(device_id: &DeviceId) -> String {
    hex::encode(&device_id[..8])
}

fn build_service_info(
    instance_label: &str,
    device_name: &str,
    device_id: &DeviceId,
    port: u16,
    pairing: bool,
) -> Result<ServiceInfo> {
    let txt: [(&str, String); 3] = [
        (TXT_KEY_ID, hex::encode(device_id)),
        (TXT_KEY_PAIRING, if pairing { "1" } else { "0" }.to_string()),
        (TXT_KEY_NAME, device_name.to_string()),
    ];
    let host_name = format!("{instance_label}.local.");

    let mut info = ServiceInfo::new(SERVICE_TYPE, instance_label, &host_name, (), port, &txt[..])
        .context("failed to build mDNS ServiceInfo")?
        .enable_addr_auto();
    // Uniqueness comes from the device id embedded in `instance_label`, so
    // we skip the (otherwise default) probe-for-conflicts delay.
    info.set_requires_probe(false);
    Ok(info)
}

fn parse_device_id(info: &ServiceInfo) -> Option<DeviceId> {
    let hex_id = info.get_property_val_str(TXT_KEY_ID)?;
    let bytes = hex::decode(hex_id).ok()?;
    bytes.try_into().ok()
}

fn first_socket_addr(info: &ServiceInfo) -> Option<SocketAddr> {
    let mut addrs: Vec<Ipv4Addr> = info.get_addresses_v4().into_iter().copied().collect();
    // Prefer a non-loopback address (relevant on hosts where the loopback
    // interface is also enabled, see module docs); `false` sorts before
    // `true`, so non-loopback addresses come first.
    addrs.sort_by_key(|ip| ip.is_loopback());
    addrs
        .into_iter()
        .next()
        .map(|ip| SocketAddr::new(ip.into(), info.get_port()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    // requires multicast; run locally and in CI linux runner via
    // `cargo test -- --ignored discovery`
    #[ignore]
    async fn two_instances_discover_each_other() {
        let (d1, _rx1) = Discovery::start([1; 32], "one", 4001).unwrap();
        let (_d2, mut rx2) = Discovery::start([2; 32], "two", 4002).unwrap();
        let ev = tokio::time::timeout(std::time::Duration::from_secs(10), rx2.recv())
            .await
            .expect("discovery timed out")
            .unwrap();
        match ev {
            DiscoveryEvent::Found {
                device_id, pairing, ..
            } => {
                assert_eq!(device_id, [1; 32]);
                assert!(!pairing);
            }
            _ => panic!(),
        }
        drop(d1);
    }
}
