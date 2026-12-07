//! Sans-IO SFU building blocks.
//!
//! Everything here is pure, allocation-free on the per-packet path, and
//! independent of the WebRTC stack and runtime, so it compiles fast and is
//! unit-tested in isolation. The room/session layer wires these into str0m.

pub mod audio_level;
pub mod codec;
pub mod munger;
pub mod red;
pub mod selector;

pub use codec::Codec;
