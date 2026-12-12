use crate::transcriber::{SpeakerSource, TranscriberCmd, SAMPLE_RATE};
use anyhow::{ensure, Context, Result};
use hound::{SampleFormat, WavSpec, WavWriter};
use rtrb::Consumer;
use rubato::{
    Resampler, SincFixedIn, SincInterpolationParameters, SincInterpolationType, WindowFunction,
};
use std::fs::File;
use std::io::BufWriter;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// Whistle supports single-pass clips up to 30 seconds.
const MAX_UTTERANCE_SAMPLES: usize = SAMPLE_RATE * 30;
/// Push incremental streaming chunks every ~240 ms (3,840 samples @ 16 kHz) for low-latency commits.
const STREAM_PUSH_SAMPLES: usize = (SAMPLE_RATE * 240) / 1000;
/// Minimum speech duration (250 ms) to filter transient clicks/pops.
const MIN_UTTERANCE_SAMPLES: usize = SAMPLE_RATE / 4;
/// Hangover silence window: 14 * 30 ms = 420 ms pause triggers utterance finalization.
const HANGOVER_FRAMES: usize = 14;

static NEXT_UTTERANCE_ID: AtomicU64 = AtomicU64::new(1);

/// Configuration for one audio capture and transcription pipeline.
///
/// `in_rate` and `channels` describe the interleaved samples written to the ring buffer.
/// The consumer downmixes those samples and resamples them to [`SAMPLE_RATE`] before writing
/// the WAV file or sending audio to the transcription actor. `running` is shared with the
/// owner thread; setting it to `false` asks the pipeline to drain complete buffered frames and
/// finalize its current utterance.
///
/// # Examples
///
/// ```ignore
/// let config = StreamPipelineConfig { /* capture source and session state */ };
/// let worker = std::thread::spawn(move || run_capture_pipeline(consumer, config));
/// ```
pub struct StreamPipelineConfig {
    /// Origin channel for archived and transcribed samples.
    pub source: SpeakerSource,
    /// Input sample rate in samples per second.
    pub in_rate: usize,
    /// Number of interleaved input channels.
    pub channels: usize,
    /// RMS threshold used to classify a frame as speech.
    pub vad_rms_threshold: f32,
    /// Destination for the mono 16 kHz WAV archive.
    pub wav_path: PathBuf,
    /// Monotonic time corresponding to the start of the session.
    pub session_epoch: Instant,
    /// Channel used to enqueue transcription work for the shared actor.
    pub tx: Sender<TranscriberCmd>,
    /// Set to false to request graceful pipeline shutdown.
    pub running: Arc<AtomicBool>,
}

/// Consumes raw interleaved float32 samples from an SPSC ring buffer, downmixes to mono,
/// resamples to 16 kHz via Sinc interpolation, archives lossless 16-bit PCM WAV to disk,
/// and drives incremental streaming + word-timestamped finalization on `WhistleActor`.
/// Captures, archives, and transcribes audio from one ring-buffer consumer.
///
/// Complete frames are processed until shutdown is requested and the remaining complete
/// frames have drained. A frame counts as speech when its RMS reaches the configured threshold;
/// short utterances below the minimum duration are discarded.
///
/// # Arguments
/// * `consumer` - SPSC consumer paired with the audio callback's producer.
/// * `cfg` - Input format, output path, VAD threshold, actor channel, and shutdown state.
///
/// # Errors
/// Returns an error for invalid input dimensions or VAD thresholds, if resampler
/// construction/processing or WAV output fails, or if the transcription actor disconnects.
pub fn run_capture_pipeline(mut consumer: Consumer<f32>, cfg: StreamPipelineConfig) -> Result<()> {
    ensure!(
        cfg.in_rate > 0,
        "Input sample rate must be greater than zero"
    );
    ensure!(
        cfg.channels > 0,
        "Input channel count must be greater than zero"
    );
    ensure!(
        cfg.vad_rms_threshold.is_finite() && cfg.vad_rms_threshold >= 0.0,
        "VAD RMS threshold must be finite and non-negative"
    );
    let spec = WavSpec {
        channels: 1,
        sample_rate: SAMPLE_RATE as u32,
        bits_per_sample: 16,
        sample_format: SampleFormat::Int,
    };
    let mut wav_writer = WavWriter::new(BufWriter::new(File::create(&cfg.wav_path)?), spec)?;

    // 30 ms analysis frame at native input sample rate
    let chunk_frames = cfg
        .in_rate
        .checked_mul(30)
        .context("Input sample rate overflowed while computing frame size")?
        / 1000;
    ensure!(
        chunk_frames > 0,
        "Input sample rate is too low for 30 ms frames"
    );
    let chunk_samples = chunk_frames
        .checked_mul(cfg.channels)
        .context("Input frame size overflowed while computing channel samples")?;
    let mut resampler = build_resampler(cfg.in_rate, SAMPLE_RATE, chunk_frames)?;

    let mut mono_accum = Vec::with_capacity(chunk_frames * 2);
    let mut utterance_buf: Vec<f32> = Vec::with_capacity(MAX_UTTERANCE_SAMPLES);
    let mut stream_pending_buf: Vec<f32> = Vec::with_capacity(STREAM_PUSH_SAMPLES * 2);
    let mut streaming_utterance = false;

    let mut active_utterance_id: Option<u64> = None;
    let mut utterance_start_sec: f64 = 0.0;
    let mut silence_frames: usize = 0;
    let mut zero_chunks: usize = 0;

    while cfg.running.load(Ordering::SeqCst) || consumer.slots() >= chunk_samples {
        if consumer.slots() < chunk_samples {
            if !cfg.running.load(Ordering::SeqCst) {
                break;
            }
            thread::sleep(Duration::from_millis(8));
            continue;
        }

        // Downmix interleaved frames to mono
        for _ in 0..chunk_frames {
            let mut sum = 0.0f32;
            for _ in 0..cfg.channels {
                if let Ok(s) = consumer.pop() {
                    sum += s;
                }
            }
            mono_accum.push(sum / cfg.channels as f32);
        }

        // Detect silent macOS TCC denial (Process Tap returns exact 0.0f32 when permission is missing)
        if mono_accum.iter().all(|&s| s == 0.0) {
            zero_chunks += 1;
            if cfg.source == SpeakerSource::Remote && zero_chunks == 100 {
                tracing::warn!(channel = "REMOTE", duration_seconds = 3.0, "Process Tap delivered only zero-valued samples; check Screen & System Audio Recording permission");
            }
        } else {
            zero_chunks = 0;
        }

        // Resample to 16 kHz mono
        let resampled = if cfg.in_rate == SAMPLE_RATE {
            std::mem::take(&mut mono_accum)
        } else {
            let out = resampler.process(&[&mono_accum], None)?;
            mono_accum.clear();
            out.into_iter()
                .next()
                .ok_or_else(|| anyhow::anyhow!("Resampler returned no output channel"))?
        };

        // Persist continuous 16 kHz mono WAV archive
        for &s in &resampled {
            let pcm_i16 = (s.clamp(-1.0, 1.0) * i16::MAX as f32) as i16;
            wav_writer.write_sample(pcm_i16)?;
        }

        // Energy + hangover VAD segmentation
        let rms = (resampled.iter().map(|s| s * s).sum::<f32>() / resampled.len() as f32).sqrt();
        if rms >= cfg.vad_rms_threshold {
            silence_frames = 0;
            if active_utterance_id.is_none() {
                let id = NEXT_UTTERANCE_ID.fetch_add(1, Ordering::Relaxed);
                active_utterance_id = Some(id);
                utterance_start_sec = cfg.session_epoch.elapsed().as_secs_f64();
                let (response_tx, response_rx) = mpsc::channel();
                cfg.tx
                    .send(TranscriberCmd::StreamStart {
                        utterance_id: id,
                        source: cfg.source,
                        session_start_sec: utterance_start_sec,
                        response: response_tx,
                    })
                    .context("Transcription actor disconnected before stream start")?;
                streaming_utterance = response_rx
                    .recv()
                    .context("Transcription actor dropped the stream-start response")?;
            }
            utterance_buf.extend_from_slice(&resampled);
            if streaming_utterance {
                stream_pending_buf.extend_from_slice(&resampled);
            }
        } else if active_utterance_id.is_some() {
            silence_frames += 1;
            utterance_buf.extend_from_slice(&resampled);
            if streaming_utterance {
                stream_pending_buf.extend_from_slice(&resampled);
            }
        }

        // Push incremental ~240 ms chunks to Whistle stream for real-time commits
        if let Some(id) = active_utterance_id.filter(|_| streaming_utterance) {
            if stream_pending_buf.len() >= STREAM_PUSH_SAMPLES {
                let chunk: Vec<f32> = stream_pending_buf.drain(..STREAM_PUSH_SAMPLES).collect();
                cfg.tx
                    .send(TranscriberCmd::StreamPush {
                        utterance_id: id,
                        pcm: chunk,
                    })
                    .context("Transcription actor disconnected while pushing audio")?;
            }
        }

        let hit_pause = active_utterance_id.is_some() && silence_frames >= HANGOVER_FRAMES;
        let hit_cap = utterance_buf.len() >= MAX_UTTERANCE_SAMPLES;

        if hit_pause || hit_cap {
            flush_utterance(
                &cfg,
                &mut active_utterance_id,
                utterance_start_sec,
                &mut utterance_buf,
                &mut stream_pending_buf,
                &mut silence_frames,
                &mut streaming_utterance,
            )?;
        }
    }

    // Flush any trailing utterance on shutdown
    if active_utterance_id.is_some() {
        flush_utterance(
            &cfg,
            &mut active_utterance_id,
            utterance_start_sec,
            &mut utterance_buf,
            &mut stream_pending_buf,
            &mut silence_frames,
            &mut streaming_utterance,
        )?;
    }

    wav_writer.finalize()?;
    Ok(())
}

fn flush_utterance(
    cfg: &StreamPipelineConfig,
    active_utterance_id: &mut Option<u64>,
    utterance_start_sec: f64,
    utterance_buf: &mut Vec<f32>,
    stream_pending_buf: &mut Vec<f32>,
    silence_frames: &mut usize,
    streaming_utterance: &mut bool,
) -> Result<()> {
    if let Some(id) = active_utterance_id.take() {
        let end_sec = cfg.session_epoch.elapsed().as_secs_f64();
        let full_pcm = std::mem::take(utterance_buf);
        // Send the final short tail before the finish marker.
        if *streaming_utterance && !stream_pending_buf.is_empty() {
            cfg.tx
                .send(TranscriberCmd::StreamPush {
                    utterance_id: id,
                    pcm: std::mem::take(stream_pending_buf),
                })
                .context("Transcription actor disconnected while flushing audio")?;
        }
        *silence_frames = 0;

        if full_pcm.len() >= MIN_UTTERANCE_SAMPLES {
            let cmd = if *streaming_utterance {
                TranscriberCmd::StreamFinish {
                    utterance_id: id,
                    source: cfg.source,
                    session_start_sec: utterance_start_sec,
                    session_end_sec: end_sec,
                    full_pcm,
                }
            } else {
                TranscriberCmd::BatchTranscribe {
                    source: cfg.source,
                    session_start_sec: utterance_start_sec,
                    session_end_sec: end_sec,
                    full_pcm,
                }
            };
            cfg.tx
                .send(cmd)
                .context("Transcription actor disconnected while finalizing audio")?;
        }
        stream_pending_buf.clear();
        *streaming_utterance = false;
    }
    Ok(())
}

fn build_resampler(in_rate: usize, out_rate: usize, chunk_size: usize) -> Result<SincFixedIn<f32>> {
    let params = SincInterpolationParameters {
        sinc_len: 128,
        f_cutoff: 0.95,
        interpolation: SincInterpolationType::Linear,
        oversampling_factor: 128,
        window: WindowFunction::BlackmanHarris2,
    };
    Ok(SincFixedIn::<f32>::new(
        out_rate as f64 / in_rate as f64,
        2.0,
        params,
        chunk_size,
        1,
    )?)
}
