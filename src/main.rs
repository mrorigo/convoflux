mod mcp;
mod subtitles;

use anyhow::Result;
use bt_whistle_scribe::{CaptureConfig, CaptureManager};
use clap::{Parser, ValueEnum};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use subtitles::SubtitleExporter;
use whistle_scribe_core::{
    Language, ModelSource, SessionConfig, TranscriptRecord, TranscriptionEvent,
};

#[derive(Parser, Debug)]
#[command(
    name = "bt-whistle-scribe",
    about = "Tap macOS Bluetooth/System audio streams and transcribe locally with Whistle or Phonon-2.5"
)]
struct Cli {
    /// Optional local path to whistle.cact weights (defaults to Weights::fetch() auto-download & cache)
    #[arg(long)]
    weights: Option<PathBuf>,

    /// Transcription backend. Phonon-2.5 produces final utterance transcripts without live partials.
    #[arg(long, value_enum, default_value = "whistle")]
    model: ModelChoice,

    /// Optional local Phonon-2.5 .tar.zst model archive (otherwise downloaded on first use).
    #[arg(long)]
    phonon_model: Option<PathBuf>,

    /// Pin transcription to one language (en, de, fr, es, it, nl, pl). Defaults to auto detection.
    #[arg(long, value_name = "CODE")]
    lang: Option<Language>,

    /// Output directory root for selected recordings and transcripts
    #[arg(long, default_value = "recordings")]
    out_dir: PathBuf,

    /// Output formats to save: wav, jsonl, vtt, srt, or none. Separate multiple formats with commas.
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "wav,jsonl,vtt,srt"
    )]
    save: Vec<OutputFormat>,

    /// Optional substring filter to select a specific input microphone (e.g., "MacBook" to avoid BT HFP degradation)
    #[arg(long)]
    mic_name: Option<String>,

    /// Disable outbound system/Bluetooth headphone tap (capture microphone only)
    #[arg(long)]
    no_remote_tap: bool,

    /// Print unfinalized speculative tail tokens (\[TAIL\]) to stderr in addition to settled \[COMMIT\] segments
    #[arg(long)]
    show_partials: bool,

    /// RMS energy threshold for speech activity detection
    #[arg(long, default_value_t = 0.012)]
    vad_threshold: f32,

    /// Run as a stdio Model Context Protocol server
    #[arg(long)]
    mcp: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum OutputFormat {
    Wav,
    Jsonl,
    Vtt,
    Srt,
    None,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
enum ModelChoice {
    #[default]
    Whistle,
    Phonon25,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    anyhow::ensure!(
        cli.weights.is_none() || cli.model == ModelChoice::Whistle,
        "--weights is only valid with --model whistle"
    );
    anyhow::ensure!(
        cli.phonon_model.is_none() || cli.model == ModelChoice::Phonon25,
        "--phonon-model is only valid with --model phonon25"
    );
    anyhow::ensure!(
        cli.lang.is_none() || cli.model == ModelChoice::Whistle,
        "--lang is not supported by Phonon-2.5 (it detects language automatically)"
    );
    anyhow::ensure!(
        !cli.show_partials || cli.model == ModelChoice::Whistle,
        "--show-partials is only supported by the Whistle streaming backend"
    );
    if cli.mcp {
        return mcp::run_stdio(mcp::McpOptions {
            weights: cli.weights,
            language: cli.lang,
            capture_remote: !cli.no_remote_tap,
            microphone_name: cli.mic_name,
            vad_threshold: cli.vad_threshold,
            model: cli.model,
            phonon_model: cli.phonon_model,
        })
        .await;
    }
    run_cli(cli)
}

fn run_cli(cli: Cli) -> Result<()> {
    tracing::debug!(model = ?cli.model, "Starting capture manager and loading model weights");

    let session_stamp = chrono::Utc::now().format("%Y%m%d_%H%M%S");
    let session_dir = cli.out_dir.join(format!("session_{session_stamp}"));
    anyhow::ensure!(
        !cli.save.contains(&OutputFormat::None) || cli.save.len() == 1,
        "--save none cannot be combined with other output formats"
    );
    let save_any = !cli.save.contains(&OutputFormat::None);
    if save_any {
        fs::create_dir_all(&session_dir)?;
    }

    let mut transcript_writer = if cli.save.contains(&OutputFormat::Jsonl) {
        let jsonl_path = session_dir.join("transcript.jsonl");
        let transcript_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&jsonl_path)?;
        Some(BufWriter::new(transcript_file))
    } else {
        None
    };
    let mut subtitle_exporter = SubtitleExporter::new(
        cli.save.contains(&OutputFormat::Vtt),
        cli.save.contains(&OutputFormat::Srt),
    );

    let model_source = match cli.model {
        ModelChoice::Whistle => cli
            .weights
            .map_or(ModelSource::DownloadIfMissing, ModelSource::Local),
        ModelChoice::Phonon25 => cli.phonon_model.map_or(
            ModelSource::Phonon25DownloadIfMissing,
            ModelSource::Phonon25Local,
        ),
    };
    let mut session_config = SessionConfig::builder().model_source(model_source);
    if let Some(language) = cli.lang {
        session_config = session_config.language(language);
    }
    let mut manager = CaptureManager::new(session_config.build()?)?;
    tracing::debug!(model = ?cli.model, "Transcription session ready");
    let capture_info = manager.start_recording(CaptureConfig {
        output_directory: session_dir.clone(),
        save_wav: cli.save.contains(&OutputFormat::Wav),
        capture_remote: !cli.no_remote_tap,
        microphone_name: cli.mic_name.clone(),
        vad_threshold: cli.vad_threshold,
    })?;

    if let Some(remote_rate) = capture_info.remote_sample_rate {
        println!(
            "[INIT] [REMOTE] Core Audio Process Tap active ({} Hz stereo -> 16 kHz mono)",
            remote_rate
        );
    }
    println!(
        "[INIT] [LOCAL]  Microphone '{}' active ({} Hz, {} ch -> 16 kHz mono)",
        capture_info.microphone_name,
        capture_info.microphone_sample_rate,
        capture_info.microphone_channels
    );

    let stop_handle = manager.stop_handle()?;
    ctrlc::set_handler(move || stop_handle.request_stop())?;
    if save_any {
        println!(
            "[READY] Capturing audio to '{}'. Press Ctrl+C to stop.",
            session_dir.display()
        );
    } else {
        println!("[READY] Capturing audio; no output files will be saved. Press Ctrl+C to stop.");
    }

    while manager.is_recording() {
        if let Some(event) = manager.recv_event_timeout(std::time::Duration::from_millis(100))? {
            handle_event(
                event,
                cli.show_partials,
                &mut transcript_writer,
                &mut subtitle_exporter,
                &session_dir,
            )?;
        }
    }

    println!("\n[STOP] Flushing audio buffers and finalizing transcripts...");
    let stop_result = manager.stop_recording();
    let shutdown_result = manager.shutdown();
    while let Some(event) = manager.try_recv_event()? {
        handle_event(
            event,
            cli.show_partials,
            &mut transcript_writer,
            &mut subtitle_exporter,
            &session_dir,
        )?;
    }
    if let Some(writer) = transcript_writer.as_mut() {
        writer.flush()?;
    }
    subtitle_exporter.flush()?;
    stop_result?;
    shutdown_result?;
    if save_any {
        println!("[DONE] Session archived in '{}'.", session_dir.display());
    } else {
        println!("[DONE] Session finished; no output files were saved.");
    }
    Ok(())
}

fn handle_event(
    event: TranscriptionEvent,
    show_partials: bool,
    transcript_writer: &mut Option<BufWriter<File>>,
    subtitle_exporter: &mut SubtitleExporter,
    session_dir: &std::path::Path,
) -> Result<()> {
    match event {
        TranscriptionEvent::Committed {
            track_id,
            media_start_seconds,
            text,
        } => println!(
            "[{media_start_seconds:07.2}s] [{}] [COMMIT] {text}",
            track_id.to_uppercase()
        ),
        TranscriptionEvent::Partial {
            track_id,
            media_start_seconds,
            text,
        } if show_partials => tracing::debug!(
            track_id,
            media_start_seconds,
            partial = %text,
            "Unfinalized transcription partial"
        ),
        TranscriptionEvent::Partial { .. } => {}
        TranscriptionEvent::Final(record) => {
            subtitle_exporter.write_record(session_dir, &record)?;
            let track_label = record.track_id.to_uppercase();
            let word_spans: Vec<String> = record
                .words
                .iter()
                .map(|word| format!("{}@{:.2}s", word.word.trim(), word.media_start_seconds))
                .collect();
            println!(
                "[{:.2}s..{:.2}s] [{}] ({}) {}\n    words: [{}]",
                record.media_start_seconds,
                record.media_end_seconds,
                track_label,
                record.language,
                record.text,
                word_spans.join(" ")
            );
            if let Some(writer) = transcript_writer.as_mut() {
                serde_json::to_writer(&mut *writer, &CliTranscriptRecord::from(record))?;
                writer.write_all(b"\n")?;
                writer.flush()?;
            }
        }
        TranscriptionEvent::Error { track_id, message } => {
            tracing::warn!(track_id, error = %message, "Utterance transcription failed");
        }
    }
    Ok(())
}

#[derive(serde::Serialize)]
struct CliTranscriptRecord {
    wall_clock_utc: chrono::DateTime<chrono::Utc>,
    source: String,
    language: String,
    session_start_sec: f64,
    session_end_sec: f64,
    text: String,
    words: Vec<CliWordTiming>,
}

#[derive(serde::Serialize)]
struct CliWordTiming {
    word: String,
    rel_start_sec: f64,
    rel_end_sec: f64,
    session_start_sec: f64,
    session_end_sec: f64,
}

impl From<TranscriptRecord> for CliTranscriptRecord {
    fn from(record: TranscriptRecord) -> Self {
        Self {
            wall_clock_utc: record.completed_at_utc,
            source: record.track_id.to_uppercase(),
            language: record.language,
            session_start_sec: record.media_start_seconds,
            session_end_sec: record.media_end_seconds,
            text: record.text,
            words: record
                .words
                .into_iter()
                .map(|word| CliWordTiming {
                    word: word.word,
                    rel_start_sec: word.utterance_start_seconds,
                    rel_end_sec: word.utterance_end_seconds,
                    session_start_sec: word.media_start_seconds,
                    session_end_sec: word.media_end_seconds,
                })
                .collect(),
        }
    }
}
