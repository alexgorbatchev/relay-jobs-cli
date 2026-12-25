//! Native remote command execution over private Unix sockets.

pub mod artifacts;

#[cfg_attr(target_os = "macos", path = "job/backend_macos.rs")]
#[cfg_attr(not(target_os = "macos"), path = "job/backend_linux.rs")]
pub mod backend;
pub mod cleanup;
pub mod config;
pub mod coordinator;
mod cpu;
pub mod diagnostic;
mod dispatch;
mod docker;
pub mod execution;
pub mod logs;
pub mod model;
mod monitor;
pub mod retention;
pub mod rpc;
pub mod server;
pub mod store;
pub mod sync;
pub mod transport;
pub mod worker;
mod workload;
