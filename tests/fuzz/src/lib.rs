#![allow(
    dead_code,
    reason = "the solana-hydrant sources are included whole and the targets use part of them"
)]

#[path = "../../../solana-hydrant/src"]
mod geyser {
    pub mod account;
    pub mod account_assembly;
    pub mod account_event;
    pub mod capture;
    pub mod filter;
    pub mod request;
    pub mod subscription;
    pub mod suffix;
    pub mod wire;
}

use geyser::suffix;
pub use geyser::{account, account_event, capture, filter, request, subscription, wire};
