use anyhow::Result;
use cactus_rs::whistle::{Language, TranscribeOptions, Weights, Whistle};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};

/// Whistle’s required mono PCM sample rate in samples per second.
///
/// Capture pipelines resample all input sources to this rate before dispatching audio.
pub const SAMPLE_RATE: usize = 16_000;

/// Identifies the audio channel that produced a transcript.
///
/// Serialized transcript records use uppercase channel names (`LOCAL` or `REMOTE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SpeakerSource {
    /// Microphone or other local input audio.
    Local,
    /// System output captured through the Core Audio process tap.
    Remote,
}

impl std::fmt::Display for SpeakerSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SpeakerSource::Local => write!(f, "LOCAL"),
            SpeakerSource::Remote => write!(f, "REMOTE"),
        }
    }
}

/// A recognized word with utterance-relative and session-relative timing.
///
/// All time values are seconds. Utterance-relative values are supplied by Whistle, while
/// session-relative values add the utterance start offset to those values.
#[derive(Debug, Clone, Serialize)]
pub struct WordTiming {
    /// Recognized word, including punctuation when supplied by Whistle.
    pub word: String,
    /// Start offset inside the utterance, in seconds.
    pub rel_start_sec: f64,
    /// End offset inside the utterance, in seconds.
    pub rel_end_sec: f64,
    /// Start time relative to the beginning of the recording, in seconds.
    pub session_start_sec: f64,
    /// End time relative to the beginning of the recording, in seconds.
    pub session_end_sec: f64,
}

/// A finalized utterance written as one JSON object per line in the session transcript.
///
/// `words` can be empty when the inference engine does not return word timestamps. Session
/// timing is monotonic relative to recording start; `wall_clock_utc` is the wall-clock anchor.
#[derive(Debug, Clone, Serialize)]
pub struct TranscriptRecord {
    /// UTC wall-clock time when this record was finalized.
    pub wall_clock_utc: DateTime<Utc>,
    /// Audio channel that produced this utterance.
    pub source: SpeakerSource,
    /// Language code reported by Whistle.
    pub language: String,
    /// Utterance start time relative to the session start, in seconds.
    pub session_start_sec: f64,
    /// Utterance end time relative to the session start, in seconds.
    pub session_end_sec: f64,
    /// Final recognized utterance text.
    pub text: String,
    /// Word-level timing data; empty if the engine returned no word timestamps.
    pub words: Vec<WordTiming>,
}

/// Commands serialized by the single Whistle inference actor.
///
/// Send commands through [`WhistleActor::sender`]. A streaming utterance starts with
/// `StreamStart`, receives zero or more `StreamPush` chunks, and ends with `StreamFinish`.
/// If the stream slot is occupied, the request can be finalized through `BatchTranscribe`.
pub enum TranscriberCmd {
    /// Start an incremental streaming session for an active utterance.
    StreamStart {
        /// Unique ID used to associate subsequent chunks with this utterance.
        utterance_id: u64,
        /// Audio channel producing the utterance.
        source: SpeakerSource,
        /// Utterance start offset from the session epoch, in seconds.
        session_start_sec: f64,
        /// Receives whether the streaming slot was granted.
        response: Sender<bool>,
    },
    /// Push 16 kHz mono PCM samples to the active Whistle stream for incremental commits.
    StreamPush {
        /// ID supplied in the corresponding `StreamStart` command.
        utterance_id: u64,
        /// 16 kHz mono floating-point PCM samples.
        pcm: Vec<f32>,
    },
    /// End the active utterance: flushes Whistle stream tail and computes word-level timestamps.
    StreamFinish {
        /// ID supplied in the corresponding `StreamStart` command.
        utterance_id: u64,
        /// Audio channel producing the utterance.
        source: SpeakerSource,
        /// Utterance start offset from the session epoch, in seconds.
        session_start_sec: f64,
        /// Utterance end offset from the session epoch, in seconds.
        session_end_sec: f64,
        /// Full 16 kHz mono utterance, used for word-timestamp finalization.
        full_pcm: Vec<f32>,
    },
    /// Fallback batch transcription if the streaming slot was busy due to simultaneous crosstalk.
    BatchTranscribe {
        /// Audio channel producing the utterance.
        source: SpeakerSource,
        /// Utterance start offset from the session epoch, in seconds.
        session_start_sec: f64,
        /// Utterance end offset from the session epoch, in seconds.
        session_end_sec: f64,
        /// Full 16 kHz mono utterance to transcribe.
        full_pcm: Vec<f32>,
    },
    /// Stop accepting work after commands already queued on the channel have been handled.
    Shutdown,
}

/// Single-engine actor owning the `cactus_rs::whistle::Whistle` instance.
///
/// INVARIANT: `cactus-rs` enforces a single Whistle model instance per process sharing one
/// engine lock. Funneling both `[LOCAL]` and `[REMOTE]` pipelines through this actor prevents
/// `Error::EngineBusy` and guarantees deterministic ordering of incremental commits and JSONL logs.
/// Owns the Whistle engine thread and accepts serialized transcription commands. Create one
/// actor for the process and clone its command sender into each capture pipeline.
pub struct WhistleActor {
    tx: Sender<TranscriberCmd>,
    handle: Option<JoinHandle<Result<()>>>,
}

impl WhistleActor {
    /// Loads the model and starts the inference actor.
    ///
    /// Uses the provided model file when `weights_path` is set; otherwise fetches the default
    /// model into the cactus cache. The actor appends finalized utterances to `jsonl_path`.
    ///
    /// # Arguments
    /// * `weights_path` - Optional local `.cact` file; `None` uses the library's model cache.
    /// * `jsonl_path` - JSONL transcript destination, created if absent.
    /// * `print_partials` - Whether speculative streaming text is shown in diagnostics.
    /// * `language` - Optional language pin; `None` enables automatic language detection.
    ///
    /// # Errors
    /// Returns an error if model loading, engine construction, file opening, or thread creation fails.
    pub fn spawn(
        weights_path: Option<&Path>,
        jsonl_path: &Path,
        print_partials: bool,
        language: Option<Language>,
    ) -> Result<Self> {
        tracing::debug!("Loading Whistle weights");
        let weights = match weights_path {
            Some(p) => Weights::from_file(p)?,
            None => Weights::fetch()?,
        };
        tracing::debug!(
            weight_bytes = weights.len(),
            "Whistle weights loaded; building engine"
        );
        let whistle = Whistle::builder(weights)
            .options(
                TranscribeOptions::new()
                    .with_language(language)
                    .with_word_timestamps(true),
            )
            .build()?;
        tracing::debug!("Whistle engine built");

        let jsonl_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(jsonl_path)?;
        let writer = BufWriter::new(jsonl_file);

        let (tx, rx) = mpsc::channel();
        let handle = thread::Builder::new()
            .name("whistle-inference-actor".into())
            .spawn(move || run_actor(whistle, rx, writer, print_partials))?;
        tracing::debug!("Whistle actor thread started");

        Ok(Self {
            tx,
            handle: Some(handle),
        })
    }

    /// Returns a sender for capture and transcription commands.
    ///
    /// Clone this sender for every producer that needs to submit transcription work. Channel
    /// sends are thread-safe and all messages are processed by the one engine-owning thread.
    pub fn sender(&self) -> Sender<TranscriberCmd> {
        self.tx.clone()
    }

    /// Stops the actor after processing commands already queued.
    ///
    /// Consumes the actor so callers cannot accidentally submit more commands after shutdown.
    /// A disconnected command channel also causes the worker to flush its JSONL writer.
    ///
    /// # Errors
    /// Returns an error if the actor thread panics or transcript output cannot be flushed.
    pub fn shutdown(mut self) -> Result<()> {
        let _ = self.tx.send(TranscriberCmd::Shutdown);
        if let Some(handle) = self.handle.take() {
            handle
                .join()
                .map_err(|_| anyhow::anyhow!("Whistle actor thread panicked"))??;
        }
        Ok(())
    }
}

impl Drop for WhistleActor {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = self.tx.send(TranscriberCmd::Shutdown);
            match handle.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::error!(error = %error, "Whistle actor failed during drop");
                }
                Err(_) => tracing::error!("Whistle actor thread panicked during drop"),
            }
        }
    }
}

fn run_actor(
    whistle: Whistle,
    rx: Receiver<TranscriberCmd>,
    mut jsonl_writer: BufWriter<File>,
    print_partials: bool,
) -> Result<()> {
    let mut engine = Box::new(whistle);
    let mut pending_batches: Vec<TranscriberCmd> = Vec::new();

    loop {
        let cmd = match rx.recv() {
            Ok(cmd) => cmd,
            Err(_) => break,
        };
        match cmd {
            TranscriberCmd::Shutdown => break,
            TranscriberCmd::StreamStart {
                utterance_id,
                source,
                session_start_sec,
                response,
            } => {
                // The engine is boxed at a stable address. The scoped stream never escapes
                // this command handler, so its mutable borrow ends before batch processing.
                let mut stream = match engine.stream() {
                    Ok(stream) => stream,
                    Err(e) => {
                        let _ = response.send(false);
                        tracing::warn!(error = %e, "Failed to open Whistle stream");
                        continue;
                    }
                };
                let _ = response.send(true);
                let mut last_committed_len = 0usize;
                loop {
                    match rx.recv() {
                        Ok(TranscriberCmd::StreamPush {
                            utterance_id: id,
                            pcm,
                        }) if id == utterance_id => match stream.push(&pcm) {
                            Ok(update) => {
                                if update.text().len() > last_committed_len {
                                    match update.text().get(last_committed_len..) {
                                        Some(delta) if !delta.trim().is_empty() => {
                                            println!("[{session_start_sec:07.2}s] [{source}] [COMMIT] {}", delta.trim());
                                        }
                                        Some(_) => {}
                                        None => tracing::warn!(
                                            channel = %source,
                                            "Whistle revised a committed prefix at a non-character boundary"
                                        ),
                                    }
                                    last_committed_len = update.text().len();
                                }
                                if print_partials && !update.pending().trim().is_empty() {
                                    tracing::debug!(channel = %source, partial = %update.pending().trim(), "Unfinalized transcription partial");
                                }
                            }
                            Err(e) => tracing::warn!(error = %e, "Whistle stream.push failed"),
                        },
                        Ok(TranscriberCmd::StreamFinish {
                            utterance_id: id,
                            source: finish_source,
                            session_start_sec: start,
                            session_end_sec: end,
                            full_pcm,
                        }) if id == utterance_id => {
                            match stream.finish() {
                                Ok(last) => {
                                    if last.text().len() > last_committed_len {
                                        match last.text().get(last_committed_len..) {
                                            Some(delta) if !delta.trim().is_empty() => {
                                                println!(
                                                    "[{start:07.2}s] [{finish_source}] [COMMIT] {}",
                                                    delta.trim()
                                                );
                                            }
                                            Some(_) => {}
                                            None => tracing::warn!(
                                                channel = %finish_source,
                                                "Whistle revised a committed prefix at a non-character boundary"
                                            ),
                                        }
                                    }
                                }
                                Err(error) => {
                                    tracing::warn!(error = %error, "Whistle stream.finish failed")
                                }
                            }
                            if let Err(e) = finalize_with_word_timestamps(
                                &mut engine,
                                finish_source,
                                start,
                                end,
                                &full_pcm,
                                &mut jsonl_writer,
                            ) {
                                tracing::warn!(error = %e, "Word-timestamp finalization failed");
                            }
                            break;
                        }
                        Ok(batch @ TranscriberCmd::BatchTranscribe { .. }) => {
                            pending_batches.push(batch)
                        }
                        Ok(TranscriberCmd::StreamStart { response, .. }) => {
                            let _ = response.send(false);
                        }
                        Ok(TranscriberCmd::Shutdown) | Err(_) => {
                            drop(stream);
                            jsonl_writer.flush()?;
                            return Ok(());
                        }
                        // Ignore chunks and finishes belonging to an utterance that lost the stream slot.
                        Ok(
                            TranscriberCmd::StreamPush { .. } | TranscriberCmd::StreamFinish { .. },
                        ) => {}
                    }
                }
                for batch in pending_batches.drain(..) {
                    process_batch(&mut engine, batch, &mut jsonl_writer);
                }
            }
            batch @ TranscriberCmd::BatchTranscribe { .. } => {
                process_batch(&mut engine, batch, &mut jsonl_writer)
            }
            // Orphaned pushes / finishes belong to a secondary utterance; its finish is handled as batch below.
            TranscriberCmd::StreamPush { .. } => {}
            TranscriberCmd::StreamFinish {
                source,
                session_start_sec,
                session_end_sec,
                full_pcm,
                ..
            } => {
                process_batch(
                    &mut engine,
                    TranscriberCmd::BatchTranscribe {
                        source,
                        session_start_sec,
                        session_end_sec,
                        full_pcm,
                    },
                    &mut jsonl_writer,
                );
            }
        }
    }
    jsonl_writer.flush()?;
    Ok(())
}

fn process_batch(whistle: &mut Whistle, cmd: TranscriberCmd, writer: &mut BufWriter<File>) {
    if let TranscriberCmd::BatchTranscribe {
        source,
        session_start_sec,
        session_end_sec,
        full_pcm,
    } = cmd
    {
        if let Err(e) = finalize_with_word_timestamps(
            whistle,
            source,
            session_start_sec,
            session_end_sec,
            &full_pcm,
            writer,
        ) {
            tracing::warn!(error = %e, "Batch transcription failed");
        }
    }
}

fn finalize_with_word_timestamps(
    whistle: &mut Whistle,
    source: SpeakerSource,
    session_start_sec: f64,
    session_end_sec: f64,
    full_pcm: &[f32],
    jsonl_writer: &mut BufWriter<File>,
) -> Result<()> {
    let transcript = whistle.transcribe(full_pcm)?;
    let text = transcript.text().trim().to_string();
    if text.is_empty() {
        return Ok(());
    }

    let raw_words = transcript.words();
    let mut words = Vec::with_capacity(raw_words.len());

    for w in raw_words {
        let rel_start = f64::from(w.start());
        let rel_end = f64::from(w.end());

        words.push(WordTiming {
            word: w.word().to_string(),
            rel_start_sec: rel_start,
            rel_end_sec: rel_end,
            session_start_sec: session_start_sec + rel_start,
            session_end_sec: session_start_sec + rel_end,
        });
    }

    // Print aligned utterance summary with word-level span
    let word_spans: Vec<String> = words
        .iter()
        .map(|w| format!("{}@{:.2}s", w.word.trim(), w.session_start_sec))
        .collect();

    println!(
        "[{session_start_sec:07.2}s..{session_end_sec:07.2}s] [{source}] ({}) {text}
    words: [{}]",
        transcript.language_code(),
        word_spans.join(" ")
    );

    let record = TranscriptRecord {
        wall_clock_utc: Utc::now(),
        source,
        language: transcript.language_code().to_string(),
        session_start_sec,
        session_end_sec,
        text,
        words,
    };

    serde_json::to_writer(&mut *jsonl_writer, &record)?;
    jsonl_writer.write_all(
        b"
",
    )?;
    jsonl_writer.flush()?;
    Ok(())
}
