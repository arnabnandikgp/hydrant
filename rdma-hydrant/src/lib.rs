mod control;
mod error;
pub mod landing;
#[cfg(target_os = "linux")]
mod linux;
mod pace;
#[cfg(not(target_os = "linux"))]
mod stub;

#[cfg(target_os = "linux")]
pub use linux::{Exporter, Remote};
#[cfg(not(target_os = "linux"))]
pub use stub::{Exporter, Remote};
pub use {
    control::{Counters, Snapshot, Stop},
    error::ConnectError,
    pace::Pace,
};
