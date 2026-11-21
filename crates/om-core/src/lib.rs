//! Host-neutral binding information and immutable memory persistence.
//!
//! Store operations are synchronous. Adapters must run them on a blocking worker,
//! not a Node event loop. Scope binding provides isolation, not authorization.

pub mod admission;
pub mod coordinator;
pub mod graph;
pub mod index;
pub mod maintenance_candidate;
pub mod membership;
pub mod memory_render;
pub mod projection;
pub mod projection_cost;
pub mod record_page;
pub mod recording;
pub mod records;
pub mod source_json;
pub mod source_prepare;
pub mod stage_candidate;
pub mod store;

pub const BINDING_API_VERSION: u32 = 24;
pub const CORE_VERSION: &str = env!("CARGO_PKG_VERSION");
