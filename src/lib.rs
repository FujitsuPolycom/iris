#![forbid(unsafe_code)]

pub mod config;
pub mod metrics;
pub mod prefix;
pub mod proxy;
pub mod router;
#[cfg(feature = "tui")]
pub mod tui;
