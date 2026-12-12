//! Reference Synck sync server: protocols 2 and 3 over existing repository
//! directories, for one owner's devices, agents and the people they give a
//! token. No users, folder permissions, encryption or mail; those are SynckHub.
//!
//! Licensed under AGPL-3.0-only. It builds on the Apache-2.0 `synck-local`
//! repository API, which anyone may use to write their own server.

mod error;
mod http;
mod jobs;
mod lock;
mod served;
mod state;
mod state_read;
pub mod tokens;
mod uploads;

pub use error::{Error, Result};
pub use http::{Server, init, router, serve};
pub use served::{Acceptance, Accepted, PackEntry, Proposal, ServedRepository, operation_key};
