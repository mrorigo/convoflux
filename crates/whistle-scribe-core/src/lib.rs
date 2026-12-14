//! Capture-independent local transcription with Cactus Whistle or Phonon-2.5.
//!
//! The core crate accepts caller-provided audio, owns one transcription engine for the process, and
//! emits typed transcription events. It does not open audio devices, install signal handlers,
//! print output, or write recordings. Utterance streams accept 16 kHz mono `f32`; Whistle emits
//! interim updates while Phonon-2.5 emits a final event after the utterance ends. Complete
//! utterances can use any supported interleaved `f32` format and are downmixed/resampled here.
//!
//! # Example
//!
//! ```no_run
//! use std::path::PathBuf;
//! use std::time::Duration;
//! use whistle_scribe_core::{
//!     AudioBuffer, AudioFormat, ModelSource, SessionConfig, TranscriptionEvent,
//!     TranscriptionSession,
//! };
//!
//! let config = SessionConfig::builder()
//!     .model_source(ModelSource::Local(PathBuf::from("whistle.cact")))
//!     .build()?;
//! let mut session = TranscriptionSession::start(config)?;
//! // Replace the zero-filled samples with real audio; silence normally has no transcript.
//! let samples = vec![0.0_f32; 48_000];
//! let format = AudioFormat::new(48_000, 1)?;
//! let audio = AudioBuffer::new(format, &samples)?;
//! session.client().transcribe("video/mix", 0.0, 1.0, audio)?;
//! while let Some(event) = session.recv_event_timeout(Duration::from_millis(100))? {
//!     if let TranscriptionEvent::Final(record) = event {
//!         println!("{}", record.text);
//!         break;
//!     }
//! }
//! session.shutdown()?;
//! # Ok::<(), whistle_scribe_core::Error>(())
//! ```

mod session;

use std::path::PathBuf;
use thiserror::Error;

pub use session::{TranscriptionClient, TranscriptionSession, UtteranceStream};

/// Required mono PCM sample rate in samples per second.
pub const SAMPLE_RATE: u32 = 16_000;

/// Maximum duration accepted for one utterance by either backend.
pub const MAX_UTTERANCE_SECONDS: u32 = 30;

/// Errors returned by the public transcription API.
#[derive(Debug, Error)]
pub enum Error {
    /// Configuration values or required model source are invalid.
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    /// An audio buffer has invalid dimensions, samples, or duration.
    #[error("invalid audio: {0}")]
    InvalidAudio(String),
    /// A media timestamp is invalid or out of order.
    #[error("invalid media timestamp: {0}")]
    InvalidTimestamp(String),
    /// The actor has stopped or its command channel is closed.
    #[error("transcription session is stopped")]
    SessionStopped,
    /// Model loading or engine construction failed.
    #[error("transcription model initialization failed: {0}")]
    Model(String),
    /// Audio resampling or processing failed.
    #[error("audio processing failed: {0}")]
    AudioProcessing(String),
    /// The inference worker could not be started.
    #[error("could not start transcription worker: {0}")]
    Thread(String),
    /// The actor thread panicked unexpectedly.
    #[error("transcription actor thread panicked")]
    ActorPanicked,
}

/// Result type used by the public API.
pub type Result<T> = std::result::Result<T, Error>;

/// A language supported by the Whistle backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Language {
    /// English (`en`).
    English,
    /// German (`de`).
    German,
    /// French (`fr`).
    French,
    /// Spanish (`es`).
    Spanish,
    /// Italian (`it`).
    Italian,
    /// Dutch (`nl`).
    Dutch,
    /// Polish (`pl`).
    Polish,
}

impl Language {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::English => "en",
            Self::German => "de",
            Self::French => "fr",
            Self::Spanish => "es",
            Self::Italian => "it",
            Self::Dutch => "nl",
            Self::Polish => "pl",
        }
    }

    pub(crate) fn cactus(self) -> cactus_rs::whistle::Language {
        match self {
            Self::English => cactus_rs::whistle::Language::En,
            Self::German => cactus_rs::whistle::Language::De,
            Self::French => cactus_rs::whistle::Language::Fr,
            Self::Spanish => cactus_rs::whistle::Language::Es,
            Self::Italian => cactus_rs::whistle::Language::It,
            Self::Dutch => cactus_rs::whistle::Language::Nl,
            Self::Polish => cactus_rs::whistle::Language::Pl,
        }
    }
}

impl std::str::FromStr for Language {
    type Err = Error;

    fn from_str(code: &str) -> Result<Self> {
        match code {
            "en" => Ok(Self::English),
            "de" => Ok(Self::German),
            "fr" => Ok(Self::French),
            "es" => Ok(Self::Spanish),
            "it" => Ok(Self::Italian),
            "nl" => Ok(Self::Dutch),
            "pl" => Ok(Self::Polish),
            _ => Err(Error::InvalidConfig(format!(
                "unsupported language code '{code}'"
            ))),
        }
    }
}

impl std::fmt::Display for Language {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.code())
    }
}

/// Selects the transcription model and where its weights come from.
#[derive(Debug, Clone)]
pub enum ModelSource {
    /// Whistle: read weights from a local `.cact` file.
    Local(PathBuf),
    /// Whistle: use the Cactus cache, downloading the model if it is missing.
    DownloadIfMissing,
    /// Read a Phonon-2.5 release archive (`.tar.zst`) from a local path.
    Phonon25Local(PathBuf),
    /// Use the Phonon-2.5 cache, downloading the model if it is missing.
    Phonon25DownloadIfMissing,
}

/// Configuration for one process-wide transcription session.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    pub(crate) model_source: ModelSource,
    pub(crate) language: Option<Language>,
}

impl SessionConfig {
    /// Starts a builder for session configuration.
    pub fn builder() -> SessionConfigBuilder {
        SessionConfigBuilder::default()
    }
}

/// Builder for [`SessionConfig`].
#[derive(Debug, Default)]
pub struct SessionConfigBuilder {
    model_source: Option<ModelSource>,
    language: Option<Language>,
}

impl SessionConfigBuilder {
    /// Sets the model file or explicit cache/download policy.
    pub fn model_source(mut self, source: ModelSource) -> Self {
        self.model_source = Some(source);
        self
    }

    /// Pins inference to one language; omit for automatic detection.
    pub fn language(mut self, language: Language) -> Self {
        self.language = Some(language);
        self
    }

    /// Validates and returns the configuration.
    pub fn build(self) -> Result<SessionConfig> {
        let model_source = self.model_source.ok_or_else(|| {
            Error::InvalidConfig("model source must be selected explicitly".into())
        })?;
        if self.language.is_some()
            && matches!(
                &model_source,
                ModelSource::Phonon25Local(_) | ModelSource::Phonon25DownloadIfMissing
            )
        {
            return Err(Error::InvalidConfig(
                "Phonon-2.5 detects language automatically and does not accept a language pin"
                    .into(),
            ));
        }
        Ok(SessionConfig {
            model_source,
            language: self.language,
        })
    }
}

/// Identifies an input track supplied by the caller.
pub type TrackId = String;

/// Audio encoding and layout for interleaved `f32` input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AudioFormat {
    sample_rate: u32,
    channels: u16,
}

impl AudioFormat {
/// Creates a format after checking the supported input rate and channel limits.
    pub fn new(sample_rate: u32, channels: u16) -> Result<Self> {
        if !(8_000..=192_000).contains(&sample_rate) || !(1..=8).contains(&channels) {
            return Err(Error::InvalidAudio(
                "sample rate must be 8–192 kHz and channel count must be 1–8".into(),
            ));
        }
        Ok(Self {
            sample_rate,
            channels,
        })
    }

    /// Returns the sample rate in samples per second.
    pub fn sample_rate(self) -> u32 {
        self.sample_rate
    }

    /// Returns the number of interleaved channels.
    pub fn channels(self) -> u16 {
        self.channels
    }
}

/// A recognized word with utterance-relative and media-timeline timestamps, in seconds.
#[derive(Debug, Clone, serde::Serialize)]
pub struct WordTiming {
    /// Recognized word, including punctuation when supplied by the backend.
    pub word: String,
    /// Start offset relative to the utterance start.
    pub utterance_start_seconds: f64,
    /// End offset relative to the utterance start.
    pub utterance_end_seconds: f64,
    /// Start offset relative to the input media timeline.
    pub media_start_seconds: f64,
    /// End offset relative to the input media timeline.
    pub media_end_seconds: f64,
}

/// A finalized transcript associated with its caller-provided track and media interval.
#[derive(Debug, Clone, serde::Serialize)]
pub struct TranscriptRecord {
    /// Caller-provided audio track identifier.
    pub track_id: TrackId,
    /// Language code reported by the backend (`und` when unavailable).
    pub language: String,
    /// Utterance start on the caller's media timeline, in seconds.
    pub media_start_seconds: f64,
    /// Utterance end on the caller's media timeline, in seconds.
    pub media_end_seconds: f64,
    /// UTC time when inference completed.
    pub completed_at_utc: chrono::DateTime<chrono::Utc>,
    /// Final recognized text.
    pub text: String,
    /// Word timings; empty when the backend provides no word timestamps.
    pub words: Vec<WordTiming>,
}

/// Incremental or finalized output from a transcription session.
#[derive(Debug, Clone)]
pub enum TranscriptionEvent {
    /// Newly committed streaming text that Whistle will not revise.
    Committed {
        /// Track that produced this text.
        track_id: TrackId,
        /// Utterance start on the media timeline, in seconds.
        media_start_seconds: f64,
        /// Newly committed text delta.
        text: String,
    },
    /// Speculative streaming text that may change after the next audio chunk.
    Partial {
        /// Track that produced this text.
        track_id: TrackId,
        /// Utterance start on the media timeline, in seconds.
        media_start_seconds: f64,
        /// Newly committed text delta.
        text: String,
    },
    /// Complete transcript for an utterance.
    Final(TranscriptRecord),
    /// An utterance could not be transcribed.
    Error {
        /// Track associated with the failed utterance.
        track_id: TrackId,
        /// Human-readable error detail.
        message: String,
    },
}

/// Borrowed interleaved `f32` audio for one complete utterance.
pub struct AudioBuffer<'a> {
    format: AudioFormat,
    samples: &'a [f32],
}

impl<'a> AudioBuffer<'a> {
    /// Validates an interleaved buffer and associates its format.
    pub fn new(format: AudioFormat, samples: &'a [f32]) -> Result<Self> {
        if samples.is_empty() || !samples.len().is_multiple_of(usize::from(format.channels)) {
            return Err(Error::InvalidAudio(
                "samples must contain complete, nonempty interleaved frames".into(),
            ));
        }
        if samples.iter().any(|sample| !sample.is_finite()) {
            return Err(Error::InvalidAudio(
                "samples must contain only finite values".into(),
            ));
        }
        let frames = samples.len() / usize::from(format.channels);
        if frames > format.sample_rate as usize * MAX_UTTERANCE_SECONDS as usize {
            return Err(Error::InvalidAudio(format!(
                "one utterance cannot exceed {MAX_UTTERANCE_SECONDS} seconds"
            )));
        }
        Ok(Self { format, samples })
    }

    /// Returns the audio format.
    pub fn format(&self) -> AudioFormat {
        self.format
    }

    /// Returns the interleaved samples.
    pub fn samples(&self) -> &'a [f32] {
        self.samples
    }
}
