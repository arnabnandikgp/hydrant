mod control;
mod error;
pub mod landing;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
mod mac;
mod pace;
mod secret;
#[cfg(not(target_os = "linux"))]
mod stub;

#[cfg(target_os = "linux")]
pub use linux::{Binding, Dialing, Exporter, Remote};
#[cfg(not(target_os = "linux"))]
pub use stub::{Binding, Dialing, Exporter, Remote};
pub use {
    control::{Counters, Snapshot, Stop},
    error::{ConnectError, SeekError},
    pace::Pace,
    secret::Secret,
};
