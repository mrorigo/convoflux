use crate::capture::{run_capture_pipeline, StreamPipelineConfig};
use crate::tap::SystemAudioTap;
use anyhow::{ensure, Context, Result};
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use rtrb::RingBuffer;
use std::collections::VecDeque;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use whistle_scribe_core::{SessionConfig, TranscriptionEvent, TranscriptionSession};

const REMOTE_RING_SAMPLES: usize = 48_000 * 4 * 2;
const LOCAL_RING_SAMPLES: usize = 48_000 * 4;

/// Options for one interval of live audio capture.
#[derive(Clone, Debug)]
pub struct CaptureConfig {
    /// Directory for WAV files and caller-managed transcript outputs.
    pub output_directory: PathBuf,
    /// Whether to archive 16 kHz mono WAV files.
    pub save_wav: bool,
    /// Whether to capture system playback as the `remote` track.
    pub capture_remote: bool,
    /// Optional case-insensitive substring used to select the microphone.
    pub microphone_name: Option<String>,
    /// RMS threshold used by voice activity detection.
    pub vad_threshold: f32,
}

/// Facts about the devices selected for an active recording.
#[derive(Clone, Debug)]
pub struct CaptureInfo {
    /// Selected microphone name.
    pub microphone_name: String,
    /// Native microphone sample rate.
    pub microphone_sample_rate: usize,
    /// Number of microphone input channels.
    pub microphone_channels: usize,
    /// Native system output sample rate, when remote capture is enabled.
    pub remote_sample_rate: Option<usize>,
}

/// A clonable stop signal that can be used by a signal handler or an RPC adapter.
#[derive(Clone)]
pub struct CaptureStopHandle {
    running: Arc<AtomicBool>,
}

impl CaptureStopHandle {
    /// Requests an orderly stop; capture workers drain their complete buffered frames.
    pub fn request_stop(&self) {
        self.running.store(false, Ordering::SeqCst);
    }
}

/// Owns the transcription session and reusable microphone/system-audio capture lifecycle.
///
/// At most one recording can be active at a time. Stop a recording to drain capture workers and
/// all transcription work before starting another interval. Transcript events remain available
/// through this manager across recording intervals.
pub struct CaptureManager {
    session: TranscriptionSession,
    active: Option<ActiveCapture>,
    pending_events: VecDeque<TranscriptionEvent>,
}

struct ActiveCapture {
    running: Arc<AtomicBool>,
    microphone_stream: Option<cpal::Stream>,
    system_tap: Option<SystemAudioTap>,
    workers: Vec<JoinHandle<Result<()>>>,
    tap_monitor: Option<JoinHandle<()>>,
    info: Option<CaptureInfo>,
}

impl CaptureManager {
    /// Loads one selected transcription model for this process and creates an idle capture manager.
    pub fn new(config: SessionConfig) -> Result<Self> {
        let session = TranscriptionSession::start(config)?;
        Ok(Self {
            session,
            active: None,
            pending_events: VecDeque::new(),
        })
    }

    /// Starts capturing the requested tracks. A prior recording must be stopped first.
    pub fn start_recording(&mut self, config: CaptureConfig) -> Result<CaptureInfo> {
        ensure!(self.active.is_none(), "a recording is already active");
        ensure!(
            config.vad_threshold.is_finite() && config.vad_threshold >= 0.0,
            "VAD RMS threshold must be finite and non-negative"
        );
        if config.save_wav {
            fs::create_dir_all(&config.output_directory)?;
        }

        self.active = Some(ActiveCapture {
            running: Arc::new(AtomicBool::new(true)),
            microphone_stream: None,
            system_tap: None,
            workers: Vec::new(),
            tap_monitor: None,
            info: None,
        });
        if let Err(start_error) = self.initialize_capture(config) {
            let stop_result = self.stop_recording();
            return match stop_result {
                Ok(()) => Err(start_error),
                Err(stop_error) => Err(start_error.context(format!(
                    "capture startup cleanup also failed: {stop_error:#}"
                ))),
            };
        }
        self.active
            .as_ref()
            .and_then(|capture| capture.info.clone())
            .context("capture initialized without device information")
    }

    fn initialize_capture(&mut self, config: CaptureConfig) -> Result<()> {
        let transcriber = self.session.client();
        let active = self.active.as_mut().expect("capture is initialized first");
        let session_epoch = Instant::now();

        if config.capture_remote {
            tracing::debug!(channel = "REMOTE", "Creating Core Audio process tap");
            let (tap_producer, tap_consumer) = RingBuffer::<f32>::new(REMOTE_RING_SAMPLES);
            let tap = SystemAudioTap::start(tap_producer)?;
            let remote_rate = tap.sample_rate as usize;
            let dropped_samples = Arc::clone(&tap.dropped_samples);
            active.system_tap = Some(tap);
            tracing::debug!(channel = "REMOTE", "Core Audio process tap created");

            let monitor_running = Arc::clone(&active.running);
            active.tap_monitor = Some(
                thread::Builder::new()
                    .name("tap-drop-monitor".into())
                    .spawn(move || {
                        let mut last = 0;
                        while monitor_running.load(Ordering::Relaxed) {
                            thread::sleep(Duration::from_secs(1));
                            let total = dropped_samples.load(Ordering::Relaxed);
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
                    })?,
            );

            let remote_config = StreamPipelineConfig {
                track_id: "remote".into(),
                in_rate: remote_rate,
                channels: 2,
                vad_rms_threshold: config.vad_threshold,
                wav_path: config
                    .save_wav
                    .then(|| config.output_directory.join("remote_tap.wav")),
                session_epoch,
                transcriber: transcriber.clone(),
                running: Arc::clone(&active.running),
            };
            active.workers.push(
                thread::Builder::new()
                    .name("capture-remote".into())
                    .spawn(move || run_capture_pipeline(tap_consumer, remote_config))?,
            );
            active.info = Some(CaptureInfo {
                microphone_name: String::new(),
                microphone_sample_rate: 0,
                microphone_channels: 0,
                remote_sample_rate: Some(remote_rate),
            });
        } else {
            tracing::debug!(channel = "REMOTE", "Tap disabled by capture configuration");
        }

        tracing::debug!("Initializing CPAL default host");
        let host = cpal::default_host();
        tracing::debug!("Selecting input microphone");
        let microphone = select_input_device(&host, config.microphone_name.as_deref())?;
        tracing::debug!("Microphone selected");
        let microphone_name = microphone.name().unwrap_or_else(|_| "unknown".to_owned());
        tracing::debug!("Querying default microphone input configuration");
        let microphone_config = microphone.default_input_config()?;
        tracing::debug!("Microphone input configuration available");
        let microphone_sample_rate = microphone_config.sample_rate().0 as usize;
        let microphone_channels = microphone_config.channels() as usize;

        let (mut microphone_producer, microphone_consumer) =
            RingBuffer::<f32>::new(LOCAL_RING_SAMPLES);
        tracing::debug!("Building microphone input stream");
        let microphone_stream = microphone.build_input_stream(
            &microphone_config.into(),
            move |data: &[f32], _| {
                let _ = microphone_producer.push_partial_slice(data);
            },
            |error| tracing::error!(channel = "LOCAL", error = %error, "Audio stream error"),
            None,
        )?;
        tracing::debug!("Starting microphone input stream");
        microphone_stream.play()?;
        tracing::debug!("Microphone input stream started");
        active.microphone_stream = Some(microphone_stream);

        let local_config = StreamPipelineConfig {
            track_id: "local".into(),
            in_rate: microphone_sample_rate,
            channels: microphone_channels,
            vad_rms_threshold: config.vad_threshold,
            wav_path: config
                .save_wav
                .then(|| config.output_directory.join("local_mic.wav")),
            session_epoch,
            transcriber,
            running: Arc::clone(&active.running),
        };
        active.workers.push(
            thread::Builder::new()
                .name("capture-local".into())
                .spawn(move || run_capture_pipeline(microphone_consumer, local_config))?,
        );

        let remote_sample_rate = active
            .info
            .as_ref()
            .and_then(|info| info.remote_sample_rate);
        active.info = Some(CaptureInfo {
            microphone_name,
            microphone_sample_rate,
            microphone_channels,
            remote_sample_rate,
        });
        Ok(())
    }

    /// Returns whether capture is active and has not been asked to stop.
    pub fn is_recording(&self) -> bool {
        self.active
            .as_ref()
            .is_some_and(|active| active.running.load(Ordering::SeqCst))
    }

    /// Gets a signal handle for stopping the current recording.
    pub fn stop_handle(&self) -> Result<CaptureStopHandle> {
        let active = self.active.as_ref().context("no recording is active")?;
        Ok(CaptureStopHandle {
            running: Arc::clone(&active.running),
        })
    }

    /// Returns the next transcript event without blocking.
    pub fn try_recv_event(&mut self) -> Result<Option<TranscriptionEvent>> {
        if let Some(event) = self.pending_events.pop_front() {
            return Ok(Some(event));
        }
        Ok(self.session.try_recv_event()?)
    }

    /// Waits for the next transcript event for at most `timeout`.
    pub fn recv_event_timeout(&mut self, timeout: Duration) -> Result<Option<TranscriptionEvent>> {
        if let Some(event) = self.pending_events.pop_front() {
            return Ok(Some(event));
        }
        Ok(self.session.recv_event_timeout(timeout)?)
    }

    /// Stops capture, drains its workers, and waits for all resulting transcriptions to finish.
    ///
    /// Events produced while stopping are retained and can be retrieved through the event methods.
    /// The loaded transcription engine remains available for a later recording interval.
    pub fn stop_recording(&mut self) -> Result<()> {
        let Some(mut active) = self.active.take() else {
            return Ok(());
        };
        active.running.store(false, Ordering::SeqCst);
        active.microphone_stream.take();
        active.system_tap.take();

        let mut stop_error = None;
        while active.workers.iter().any(|worker| !worker.is_finished()) {
            if let Err(error) = self.collect_events() {
                stop_error.get_or_insert(error);
            }
            thread::sleep(Duration::from_millis(10));
        }

        let mut worker_error = None;
        for worker in active.workers.drain(..) {
            match worker.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) if worker_error.is_none() => worker_error = Some(error),
                Ok(Err(_)) => {}
                Err(_) if worker_error.is_none() => {
                    worker_error = Some(anyhow::anyhow!("capture thread panicked"))
                }
                Err(_) => {}
            }
        }
        if let Some(monitor) = active.tap_monitor.take() {
            if monitor.join().is_err() && worker_error.is_none() {
                worker_error = Some(anyhow::anyhow!("tap monitor thread panicked"));
            }
        }
        if let Err(error) = self.session.flush() {
            stop_error.get_or_insert_with(|| error.into());
        }
        if let Err(error) = self.collect_events() {
            stop_error.get_or_insert(error);
        }
        if let Some(error) = worker_error {
            stop_error.get_or_insert(error);
        }
        stop_error.map_or(Ok(()), Err)
    }

    /// Stops any active recording and shuts down the transcription worker.
    pub fn shutdown(&mut self) -> Result<()> {
        let stop_result = self.stop_recording();
        let shutdown_result = self.session.shutdown();
        let drain_result = self.collect_events();
        stop_result?;
        shutdown_result?;
        drain_result
    }

    fn collect_events(&mut self) -> Result<()> {
        while let Some(event) = self.session.try_recv_event()? {
            self.pending_events.push_back(event);
        }
        Ok(())
    }
}

impl Drop for CaptureManager {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown() {
            tracing::error!(error = %error, "Capture manager failed to shut down cleanly");
        }
    }
}

fn select_input_device(host: &cpal::Host, filter: Option<&str>) -> Result<cpal::Device> {
    if let Some(needle) = filter {
        let needle_lower = needle.to_lowercase();
        for device in host.input_devices()? {
            if let Ok(name) = device.name() {
                if name.to_lowercase().contains(&needle_lower) {
                    return Ok(device);
                }
            }
        }
        anyhow::bail!("No input audio device matching substring '{needle}'");
    }
    host.default_input_device()
        .context("No default input audio device found")
}
