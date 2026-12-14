//! Live macOS audio capture and local transcription for agent and media workflows.
//!
//! [`CaptureManager`] owns the microphone and optional system-audio capture lifecycle and sends
//! transcript events from both tracks through one selected transcription engine. Callers are responsible for
//! draining events while recording and should run capture lifecycle methods on a control thread.

mod capture;
pub mod capture_manager;
mod tap;

pub use capture_manager::{CaptureConfig, CaptureInfo, CaptureManager, CaptureStopHandle};
