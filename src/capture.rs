use anyhow::{ensure, Context, Result};
use hound::{SampleFormat, WavSpec, WavWriter};
use rtrb::Consumer;
use rubato::{
    Resampler, SincFixedIn, SincInterpolationParameters, SincInterpolationType, WindowFunction,
};
use std::fs::File;
use std::io::BufWriter;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use whistle_scribe_core::{
    TranscriptionClient, UtteranceStream, MAX_UTTERANCE_SECONDS, SAMPLE_RATE,
};

/// Minimum speech duration (250 ms) to filter transient clicks/pops.
const MIN_UTTERANCE_SAMPLES: usize = SAMPLE_RATE as usize / 4;
/// Hangover silence window: 14 * 30 ms = 420 ms pause triggers utterance finalization.
const HANGOVER_FRAMES: usize = 14;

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
    /// Identifier included in transcription events.
    pub track_id: String,
    /// Input sample rate in samples per second.
    pub in_rate: usize,
    /// Number of interleaved input channels.
    pub channels: usize,
    /// RMS threshold used to classify a frame as speech.
    pub vad_rms_threshold: f32,
    /// Optional destination for the mono 16 kHz WAV archive.
    pub wav_path: Option<PathBuf>,
    /// Monotonic time corresponding to the start of the session.
    pub session_epoch: Instant,
    /// Handle for submitting utterance audio to the shared inference session.
    pub transcriber: TranscriptionClient,
    /// Set to false to request graceful pipeline shutdown.
    pub running: Arc<AtomicBool>,
}

/// Consumes raw interleaved float32 samples from an SPSC ring buffer, downmixes to mono,
/// resamples to 16 kHz via Sinc interpolation, archives lossless 16-bit PCM WAV to disk,
/// and submits timestamped utterances through the public transcription session.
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
        sample_rate: SAMPLE_RATE,
        bits_per_sample: 16,
        sample_format: SampleFormat::Int,
    };
    let mut wav_writer = match cfg.wav_path.as_ref() {
        Some(path) => Some(WavWriter::new(BufWriter::new(File::create(path)?), spec)?),
        None => None,
    };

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
    let mut resampler = build_resampler(cfg.in_rate, SAMPLE_RATE as usize, chunk_frames)?;

    let mut mono_accum = Vec::with_capacity(chunk_frames * 2);
    let mut active_utterance: Option<UtteranceStream> = None;
    let mut utterance_samples = 0usize;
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
            if cfg.track_id == "remote" && zero_chunks == 100 {
                tracing::warn!(channel = "REMOTE", duration_seconds = 3.0, "Process Tap delivered only zero-valued samples; check Screen & System Audio Recording permission");
            }
        } else {
            zero_chunks = 0;
        }

        // Resample to 16 kHz mono
        let resampled = if cfg.in_rate == SAMPLE_RATE as usize {
            std::mem::take(&mut mono_accum)
        } else {
            let out = resampler.process(&[&mono_accum], None)?;
            mono_accum.clear();
            out.into_iter()
                .next()
                .ok_or_else(|| anyhow::anyhow!("Resampler returned no output channel"))?
        };

        // Persist continuous 16 kHz mono WAV archive
        if let Some(writer) = wav_writer.as_mut() {
            for &s in &resampled {
                let pcm_i16 = (s.clamp(-1.0, 1.0) * i16::MAX as f32) as i16;
                writer.write_sample(pcm_i16)?;
            }
        }

        // Energy + hangover VAD segmentation
        let rms = (resampled.iter().map(|s| s * s).sum::<f32>() / resampled.len() as f32).sqrt();
        if rms >= cfg.vad_rms_threshold {
            silence_frames = 0;
            if active_utterance.is_none() {
                let utterance_start_sec = cfg.session_epoch.elapsed().as_secs_f64();
                active_utterance = Some(
                    cfg.transcriber
                        .begin_utterance(cfg.track_id.clone(), utterance_start_sec)?,
                );
            }
            if let Some(utterance) = active_utterance.as_mut() {
                utterance.push_pcm_16khz_mono(&resampled)?;
            }
            utterance_samples += resampled.len();
        } else if active_utterance.is_some() {
            silence_frames += 1;
            if let Some(utterance) = active_utterance.as_mut() {
                utterance.push_pcm_16khz_mono(&resampled)?;
            }
        }
        let hit_pause = active_utterance.is_some() && silence_frames >= HANGOVER_FRAMES;
        let hit_cap = utterance_samples >= MAX_UTTERANCE_SECONDS as usize * SAMPLE_RATE as usize;

        if hit_pause || hit_cap {
            flush_utterance(
                &cfg,
                &mut active_utterance,
                &mut utterance_samples,
                &mut silence_frames,
            )?;
        }
    }

    // Flush any trailing utterance on shutdown
    if active_utterance.is_some() {
        flush_utterance(
            &cfg,
            &mut active_utterance,
            &mut utterance_samples,
            &mut silence_frames,
        )?;
    }

    if let Some(writer) = wav_writer {
        writer.finalize()?;
    }
    Ok(())
}

fn flush_utterance(
    cfg: &StreamPipelineConfig,
    active_utterance: &mut Option<UtteranceStream>,
    utterance_samples: &mut usize,
    silence_frames: &mut usize,
) -> Result<()> {
    if let Some(utterance) = active_utterance.take() {
        let end_sec = cfg.session_epoch.elapsed().as_secs_f64();
        *silence_frames = 0;

        if *utterance_samples >= MIN_UTTERANCE_SAMPLES {
            utterance.finish(end_sec)?;
        }
        *utterance_samples = 0;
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
