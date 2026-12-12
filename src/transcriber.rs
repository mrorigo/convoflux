use anyhow::Result;
use cactus_rs::whistle::{Language, TranscribeOptions, Weights, Whistle};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};

pub const SAMPLE_RATE: usize = 16_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SpeakerSource {
    Local,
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

#[derive(Debug, Clone, Serialize)]
pub struct WordTiming {
    pub word: String,
    /// Relative start offset inside the utterance (seconds)
    pub rel_start_sec: f64,
    /// Relative end offset inside the utterance (seconds)
    pub rel_end_sec: f64,
    /// Session-anchored start timestamp (seconds since recording start)
    pub session_start_sec: f64,
    /// Session-anchored end timestamp (seconds since recording start)
    pub session_end_sec: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TranscriptRecord {
    pub wall_clock_utc: DateTime<Utc>,
    pub source: SpeakerSource,
    pub language: String,
    pub session_start_sec: f64,
    pub session_end_sec: f64,
    pub text: String,
    pub words: Vec<WordTiming>,
}

pub enum TranscriberCmd {
    /// Start an incremental streaming session for an active utterance.
    StreamStart {
        utterance_id: u64,
        source: SpeakerSource,
        session_start_sec: f64,
        response: Sender<bool>,
    },
    /// Push 16 kHz mono PCM samples to the active Whistle stream for incremental commits.
    StreamPush {
        utterance_id: u64,
        pcm: Vec<f32>,
    },
    /// End the active utterance: flushes Whistle stream tail and computes word-level timestamps.
    StreamFinish {
        utterance_id: u64,
        source: SpeakerSource,
        session_start_sec: f64,
        session_end_sec: f64,
        full_pcm: Vec<f32>,
    },
    /// Fallback batch transcription if the streaming slot was busy due to simultaneous crosstalk.
    BatchTranscribe {
        source: SpeakerSource,
        session_start_sec: f64,
        session_end_sec: f64,
        full_pcm: Vec<f32>,
    },
    Shutdown,
}

/// Single-engine actor owning the `cactus_rs::whistle::Whistle` instance.
///
/// INVARIANT: `cactus-rs` enforces a single Whistle model instance per process sharing one
/// engine lock. Funneling both `[LOCAL]` and `[REMOTE]` pipelines through this actor prevents
/// `Error::EngineBusy` and guarantees deterministic ordering of incremental commits and JSONL logs.
pub struct WhistleActor {
    tx: Sender<TranscriberCmd>,
    handle: Option<JoinHandle<Result<()>>>,
}

impl WhistleActor {
    pub fn spawn(
        weights_path: Option<&Path>,
        jsonl_path: &Path,
        print_partials: bool,
        language: Option<Language>,
    ) -> Result<Self> {
        eprintln!("[TRACE] Loading Whistle weights");
        let weights = match weights_path {
            Some(p) => Weights::from_file(p)?,
            None => Weights::fetch()?,
        };
        eprintln!(
            "[TRACE] Whistle weights loaded ({} bytes); building engine",
            weights.len()
        );
        let whistle = Whistle::builder(weights)
            .options(TranscribeOptions::new().with_language(language))
            .build()?;
        eprintln!("[TRACE] Whistle engine built");

        let jsonl_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(jsonl_path)?;
        let writer = BufWriter::new(jsonl_file);

        let (tx, rx) = mpsc::channel();
        let handle = thread::Builder::new()
            .name("whistle-inference-actor".into())
            .spawn(move || run_actor(whistle, rx, writer, print_partials))?;
        eprintln!("[TRACE] Whistle actor thread started");

        Ok(Self {
            tx,
            handle: Some(handle),
        })
    }

    pub fn sender(&self) -> Sender<TranscriberCmd> {
        self.tx.clone()
    }

    pub fn shutdown(mut self) -> Result<()> {
        let _ = self.tx.send(TranscriberCmd::Shutdown);
        if let Some(handle) = self.handle.take() {
            handle.join().expect("whistle-inference-actor panicked")?;
        }
        Ok(())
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
                        eprintln!("[WARN] Failed to open Whistle stream: {e}");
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
                                    let delta = update.text()[last_committed_len..].trim();
                                    if !delta.is_empty() {
                                        println!("[{session_start_sec:07.2}s] [{source}] [COMMIT] {delta}");
                                    }
                                    last_committed_len = update.text().len();
                                }
                                if print_partials && !update.pending().trim().is_empty() {
                                    eprintln!(
                                        "           [{source}] [TAIL]   {}",
                                        update.pending().trim()
                                    );
                                }
                            }
                            Err(e) => eprintln!("[WARN] Whistle stream.push error: {e}"),
                        },
                        Ok(TranscriberCmd::StreamFinish {
                            utterance_id: id,
                            source: finish_source,
                            session_start_sec: start,
                            session_end_sec: end,
                            full_pcm,
                        }) if id == utterance_id => {
                            if let Ok(last) = stream.finish() {
                                if last.text().len() > last_committed_len {
                                    let delta = last.text()[last_committed_len..].trim();
                                    if !delta.is_empty() {
                                        println!(
                                            "[{start:07.2}s] [{finish_source}] [COMMIT] {delta}"
                                        );
                                    }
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
                                eprintln!("[WARN] Word-timestamp finalization failed: {e}");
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
            eprintln!("[WARN] Batch transcription failed: {e}");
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

    let utterance_duration = (session_end_sec - session_start_sec).max(0.0);
    let raw_words = transcript.words();
    let mut words = Vec::with_capacity(raw_words.len());

    for (idx, w) in raw_words.iter().enumerate() {
        let rel_start = w.start() as f64;
        let rel_end = if idx + 1 < raw_words.len() {
            (raw_words[idx + 1].start() as f64).max(rel_start)
        } else {
            utterance_duration.max(rel_start)
        };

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
