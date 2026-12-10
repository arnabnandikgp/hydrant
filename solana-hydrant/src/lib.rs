mod account;
#[cfg(feature = "server")]
mod account_assembly;
pub mod account_event;
#[cfg(feature = "server")]
mod capture;
#[cfg(feature = "server")]
mod capture_source;
#[cfg(feature = "server")]
mod cli;
pub mod client;
#[cfg(feature = "server")]
mod filter;
#[cfg(feature = "server")]
mod grpc;
#[cfg(feature = "server")]
mod pipeline;
#[cfg(feature = "server")]
mod rejecting;
#[cfg(feature = "server")]
mod request;
#[cfg(feature = "server")]
mod routes;
#[cfg(feature = "server")]
mod serve;
#[cfg(feature = "server")]
mod subscription;
mod suffix;
#[cfg(all(test, feature = "server"))]
mod tests;
#[cfg(feature = "server")]
mod wire;

#[cfg(feature = "server")]
pub use cli::run;

#[cfg(feature = "server")]
#[doc(hidden)]
pub mod bench {
    pub use crate::{
        account::AccountMeta,
        account_assembly::AccountLanes,
        capture::{CaptureReader, CaptureRecord},
        capture_source::{CaptureLanes, CaptureSource, open_reader},
        filter::{AccountFilter, DataSlice, Memcmp},
        pipeline::{PipelineConfig, run as run_pipeline},
        routes::Routes,
        serve::Args,
        subscription::Subscription,
        wire::{filter_name, framed},
    };
    pub use grpc_hydrant::frames::Head;
}

pub use account::{AccountMeta, SCHEMA};
pub use account_event::{AccountHeader, AccountPublisher};
pub use client::{Account, AttachError, Cause, Incomplete, Received, Receiver};
