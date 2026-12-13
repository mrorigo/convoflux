mod capture;
mod subtitles;
mod tap;

use anyhow::{Context, Result};
use capture::{run_capture_pipeline, StreamPipelineConfig};
use clap::{Parser, ValueEnum};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use rtrb::RingBuffer;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;
use subtitles::SubtitleExporter;
use tap::SystemAudioTap;
use whistle_scribe_core::{
    Language, ModelSource, SessionConfig, TranscriptRecord, TranscriptionEvent,
    TranscriptionSession,
};

#[derive(Parser, Debug)]
#[command(
    name = "bt-whistle-scribe",
    about = "Tap macOS Bluetooth/System audio streams and transcribe locally with cactus-rs (Whistle)"
)]
struct Cli {
    /// Optional local path to whistle.cact weights (defaults to Weights::fetch() auto-download & cache)
    #[arg(long)]
    weights: Option<PathBuf>,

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
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum OutputFormat {
    Wav,
    Jsonl,
    Vtt,
    Srt,
    None,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_target(false)
        .init();
    let cli = Cli::parse();
    tracing::debug!("Starting Whistle actor and loading model weights");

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
    let model_source = match cli.weights {
        Some(path) => ModelSource::Local(path),
        None => ModelSource::DownloadIfMissing,
    };
    let mut config = SessionConfig::builder().model_source(model_source);
    if let Some(language) = cli.lang {
        config = config.language(language);
    }
    let mut session = TranscriptionSession::start(config.build()?)?;
    tracing::debug!("Whistle session ready");
    let tx = session.client();

    let running = Arc::new(AtomicBool::new(true));
    let ctrlc_flag = Arc::clone(&running);
    ctrlc::set_handler(move || {
        ctrlc_flag.store(false, Ordering::SeqCst);
    })?;

    let session_epoch = Instant::now();
    let mut worker_handles = Vec::new();

    // --- Channel 1: Outbound System / Bluetooth Headphone Audio ([REMOTE]) ---
    let sys_tap = if !cli.no_remote_tap {
        tracing::debug!(channel = "REMOTE", "Creating Core Audio process tap");
        let (tap_prod, tap_cons) = RingBuffer::<f32>::new(48_000 * 4 * 2);
        let tap = SystemAudioTap::start(tap_prod)?;
        tracing::debug!(channel = "REMOTE", "Core Audio process tap created");
        let tap_rate = tap.sample_rate as usize;
        let dropped = Arc::clone(&tap.dropped_samples);
        let report_running = Arc::clone(&running);
        thread::Builder::new()
            .name("tap-drop-monitor".into())
            .spawn(move || {
                let mut last = 0;
                while report_running.load(Ordering::Relaxed) {
                    thread::sleep(std::time::Duration::from_secs(1));
                    let total = dropped.load(Ordering::Relaxed);
                    if total > last {
                        tracing::warn!(
                            channel = "REMOTE",
                            dropped_samples = total - last,
                            total_dropped_samples = total,
                            "Ring buffer pressure dropped audio samples"
                        );
                        last = total;
                    }
                }
            })?;
        println!(
            "[INIT] [REMOTE] Core Audio Process Tap active ({} Hz stereo -> 16 kHz mono)",
            tap_rate
        );

        let remote_cfg = StreamPipelineConfig {
            track_id: "remote".into(),
            in_rate: tap_rate,
            channels: 2,
            vad_rms_threshold: cli.vad_threshold,
            wav_path: cli
                .save
                .contains(&OutputFormat::Wav)
                .then(|| session_dir.join("remote_tap.wav")),
            session_epoch,
            transcriber: tx.clone(),
            running: Arc::clone(&running),
        };
        worker_handles.push(
            thread::Builder::new()
                .name("capture-remote".into())
                .spawn(move || run_capture_pipeline(tap_cons, remote_cfg))?,
        );
        Some(tap)
    } else {
        tracing::debug!(channel = "REMOTE", "Tap disabled by --no-remote-tap");
        None
    };

    // --- Channel 2: Active Bluetooth or Built-in Microphone ([LOCAL]) ---
    tracing::debug!("Initializing CPAL default host");
    let host = cpal::default_host();
    tracing::debug!("Selecting input microphone");
    let mic_device = select_input_device(&host, cli.mic_name.as_deref())?;
    tracing::debug!("Microphone selected");
    let mic_label = mic_device.name().unwrap_or_else(|_| "unknown".into());
    tracing::debug!("Querying default microphone input configuration");
    let mic_config = mic_device.default_input_config()?;
    tracing::debug!("Microphone input configuration available");
    let mic_rate = mic_config.sample_rate().0 as usize;
    let mic_channels = mic_config.channels() as usize;

    println!(
        "[INIT] [LOCAL]  Microphone '{}' active ({} Hz, {} ch -> 16 kHz mono)",
        mic_label, mic_rate, mic_channels
    );

    let (mut mic_prod, mic_cons) = RingBuffer::<f32>::new(48_000 * 4);
    tracing::debug!("Building microphone input stream");
    let mic_stream = mic_device.build_input_stream(
        &mic_config.into(),
        move |data: &[f32], _| {
            let _ = mic_prod.push_partial_slice(data);
        },
        |err| tracing::error!(channel = "LOCAL", error = %err, "Audio stream error"),
        None,
    )?;
    tracing::debug!("Starting microphone input stream");
    mic_stream.play()?;
    tracing::debug!("Microphone input stream started");

    let local_cfg = StreamPipelineConfig {
        track_id: "local".into(),
        in_rate: mic_rate,
        channels: mic_channels,
        vad_rms_threshold: cli.vad_threshold,
        wav_path: cli
            .save
            .contains(&OutputFormat::Wav)
            .then(|| session_dir.join("local_mic.wav")),
        session_epoch,
        transcriber: tx,
        running: Arc::clone(&running),
    };
    worker_handles.push(
        thread::Builder::new()
            .name("capture-local".into())
            .spawn(move || run_capture_pipeline(mic_cons, local_cfg))?,
    );

    println!(
        "[READY] Saving WAV + word-timestamped JSONL to '{}'. Press Ctrl+C to stop.",
        session_dir.display()
    );

    while running.load(Ordering::SeqCst) {
        if let Some(event) = session.recv_event_timeout(std::time::Duration::from_millis(100))? {
            handle_event(
                event,
                cli.show_partials,
                &mut transcript_writer,
                &mut subtitle_exporter,
                &session_dir,
            )?;
        }
    }

    println!(
        "
[STOP] Flushing audio buffers and finalizing transcripts..."
    );
    drop(mic_stream);
    drop(sys_tap);

    while worker_handles.iter().any(|handle| !handle.is_finished()) {
        if let Some(event) = session.recv_event_timeout(std::time::Duration::from_millis(50))? {
            handle_event(
                event,
                cli.show_partials,
                &mut transcript_writer,
                &mut subtitle_exporter,
                &session_dir,
            )?;
        }
    }
    let workers_result = worker_handles.into_iter().try_for_each(|handle| {
        handle
            .join()
            .map_err(|_| anyhow::anyhow!("Capture thread panicked"))?
    });
    session.shutdown()?;
    while let Some(event) = session.try_recv_event()? {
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
    workers_result?;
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

fn select_input_device(host: &cpal::Host, filter: Option<&str>) -> Result<cpal::Device> {
    if let Some(needle) = filter {
        let needle_lower = needle.to_lowercase();
        for dev in host.input_devices()? {
            if let Ok(name) = dev.name() {
                if name.to_lowercase().contains(&needle_lower) {
                    return Ok(dev);
                }
            }
        }
        anyhow::bail!("No input audio device matching substring '{needle}'");
    }
    host.default_input_device()
        .context("No default input audio device found")
}
