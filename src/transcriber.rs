use anyhow::Result;
use cactus_rs::whistle::{Weights, Whistle};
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
    pub fn spawn(weights_path: Option<&Path>, jsonl_path: &Path, print_partials: bool) -> Result<Self> {
        let weights = match weights_path {
            Some(p) => Weights::from_file(p)?,
            None => Weights::fetch()?,
        };
        let whistle = Whistle::builder(weights).build()?;

        let jsonl_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(jsonl_path)?;
        let writer = BufWriter::new(jsonl_file);

        let (tx, rx) = mpsc::channel();
        let handle = thread::Builder::new()
            .name("whistle-inference-actor".into())
            .spawn(move || run_actor(whistle, rx, writer, print_partials))?;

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
    mut whistle: Whistle,
    rx: Receiver<TranscriberCmd>,
    mut jsonl_writer: BufWriter<File>,
    print_partials: bool,
) -> Result<()> {
    // Active incremental stream state (at most one live stream at a time; crosstalk queues as BatchTranscribe)
    let mut active_stream: Option<(u64, SpeakerSource, f64, cactus_rs::whistle::Stream<'_>)> = None;
    let mut last_committed_len: usize = 0;

    while let Ok(cmd) = rx.recv() {
        match cmd {
            TranscriberCmd::Shutdown => {
                if let Some((_, _, _, stream)) = active_stream.take() {
                    let _ = stream.finish();
                }
                jsonl_writer.flush()?;
                break;
            }

            TranscriberCmd::StreamStart {
                utterance_id,
                source,
                session_start_sec,
            } => {
                // Only open live stream if engine is idle; otherwise StreamFinish falls back to full_pcm
                if active_stream.is_none() {
                    match whistle.stream() {
                        Ok(stream) => {
                            active_stream = Some((utterance_id, source, session_start_sec, stream));
                            last_committed_len = 0;
                        }
                        Err(e) => {
                            eprintln!("[WARN] Failed to open Whistle stream: {e}");
                        }
                    }
                }
            }

            TranscriberCmd::StreamPush { utterance_id, pcm } => {
                if let Some((active_id, source, start_sec, ref mut stream)) = active_stream {
                    if active_id == utterance_id {
                        match stream.push(&pcm) {
                            Ok(update) => {
                                let committed = update.text();
                                let pending = update.pending();

                                // Emit newly settled incremental commits immediately
                                if committed.len() > last_committed_len {
                                    let delta = committed[last_committed_len..].trim();
                                    if !delta.is_empty() {
                                        println!("[{start_sec:07.2}s] [{source}] [COMMIT] {delta}");
                                    }
                                    last_committed_len = committed.len();
                                }

                                if print_partials && !pending.trim().is_empty() {
                                    eprintln!("           [{source}] [TAIL]   {}", pending.trim());
                                }
                            }
                            Err(e) => {
                                eprintln!("[WARN] Whistle stream.push error: {e}");
                            }
                        }
                    }
                }
            }

            TranscriberCmd::StreamFinish {
                utterance_id,
                source,
                session_start_sec,
                session_end_sec,
                full_pcm,
            } => {
                // If this utterance owned the active stream, flush its final committed tail
                if active_stream
                    .as_ref()
                    .map(|(id, _, _, _)| *id == utterance_id)
                    .unwrap_or(false)
                {
                    let (_, _, _, stream) = active_stream.take().unwrap();
                    if let Ok(last) = stream.finish() {
                        let committed = last.text();
                        if committed.len() > last_committed_len {
                            let delta = committed[last_committed_len..].trim();
                            if !delta.is_empty() {
                                println!(
                                    "[{session_start_sec:07.2}s] [{source}] [COMMIT] {delta}"
                                );
                            }
                        }
                    }
                    last_committed_len = 0;
                }

                // Run word-level timestamp alignment pass over the completed utterance buffer
                if let Err(e) = finalize_with_word_timestamps(
                    &mut whistle,
                    source,
                    session_start_sec,
                    session_end_sec,
                    &full_pcm,
                    &mut jsonl_writer,
                ) {
                    eprintln!("[WARN] Word-timestamp finalization failed: {e}");
                }
            }

            TranscriberCmd::BatchTranscribe {
                source,
                session_start_sec,
                session_end_sec,
                full_pcm,
            } => {
                if let Err(e) = finalize_with_word_timestamps(
                    &mut whistle,
                    source,
                    session_start_sec,
                    session_end_sec,
                    &full_pcm,
                    &mut jsonl_writer,
                ) {
                    eprintln!("[WARN] Batch transcription failed: {e}");
                }
            }
        }
    }

    Ok(())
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
    jsonl_writer.write_all(b"
")?;
    jsonl_writer.flush()?;
    Ok(())
}
