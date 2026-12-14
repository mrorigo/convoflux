use crate::{
    AudioBuffer, Error, Language, ModelSource, Result, SessionConfig, TrackId, TranscriptRecord,
    TranscriptionEvent, WordTiming, MAX_UTTERANCE_SECONDS, SAMPLE_RATE,
};
use cactus_rs::whistle::{TranscribeOptions, Weights, Whistle};
use chrono::Utc;
use rubato::{
    Resampler, SincFixedIn, SincInterpolationParameters, SincInterpolationType, WindowFunction,
};
use std::collections::VecDeque;
use std::fmt::Display;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const COMMAND_CAPACITY: usize = 32;
const EVENT_CAPACITY: usize = 128;
const MAX_PENDING_BATCHES: usize = 16;
const STREAM_PUSH_SAMPLES: usize = (SAMPLE_RATE as usize * 240) / 1000;

/// A session client that can submit independent tracks to the shared transcription engine.
///
/// Commands use a bounded queue. Submission methods can block under backpressure and must not
/// be called from a real-time audio callback.
#[derive(Clone)]
pub struct TranscriptionClient {
    tx: SyncSender<Command>,
}

/// Owns the selected model worker and receives events produced by its audio tracks.
///
/// The bounded event queue must be drained during long sessions. If it fills, inference pauses
/// until the caller consumes more events; input submission then experiences backpressure.
pub struct TranscriptionSession {
    client: TranscriptionClient,
    events: Receiver<TranscriptionEvent>,
    pending_events: VecDeque<TranscriptionEvent>,
    worker: Option<JoinHandle<Result<()>>>,
}

/// Incremental utterance input. Call [`finish`](Self::finish) to finalize it.
pub struct UtteranceStream {
    tx: SyncSender<Command>,
    id: u64,
    track_id: TrackId,
    start_seconds: f64,
    streaming: bool,
    finished: bool,
    pcm: Vec<f32>,
    pending: Vec<f32>,
}

enum Command {
    Start {
        id: u64,
        track_id: TrackId,
        start_seconds: f64,
        response: mpsc::Sender<bool>,
    },
    Push {
        id: u64,
        pcm: Vec<f32>,
    },
    Finish {
        id: u64,
        track_id: TrackId,
        start_seconds: f64,
        end_seconds: f64,
        pcm: Vec<f32>,
    },
    Batch {
        track_id: TrackId,
        start_seconds: f64,
        end_seconds: f64,
        pcm: Vec<f32>,
    },
    Abort {
        id: u64,
    },
    Flush(mpsc::Sender<()>),
    Shutdown,
}

impl TranscriptionSession {
    /// Loads the selected model and starts the one engine-owning worker for this process.
    ///
    /// The caller must choose a model source explicitly. Download variants may access the
    /// network while loading; local variants read only the supplied path.
    pub fn start(config: SessionConfig) -> Result<Self> {
        let engine = match config.model_source {
            ModelSource::Local(path) => InferenceEngine::Whistle(load_whistle(
                Weights::from_file(path).map_err(|error| Error::Model(error.to_string()))?,
                config.language,
            )?),
            ModelSource::Phonon25Local(path) => {
                #[cfg(feature = "phonon-25")]
                {
                    InferenceEngine::Phonon(load_phonon(Some(path))?)
                }
                #[cfg(not(feature = "phonon-25"))]
                {
                    let _ = path;
                    return Err(Error::Model(
                        "Phonon-2.5 support is disabled; enable the `phonon-25` feature".into(),
                    ));
                }
            }
            ModelSource::DownloadIfMissing => InferenceEngine::Whistle(load_whistle(
                Weights::fetch().map_err(|error| Error::Model(error.to_string()))?,
                config.language,
            )?),
            ModelSource::Phonon25DownloadIfMissing => {
                #[cfg(feature = "phonon-25")]
                {
                    InferenceEngine::Phonon(load_phonon(None)?)
                }
                #[cfg(not(feature = "phonon-25"))]
                {
                    return Err(Error::Model(
                        "Phonon-2.5 support is disabled; enable the `phonon-25` feature".into(),
                    ));
                }
            }
        };
        let (command_tx, command_rx) = mpsc::sync_channel(COMMAND_CAPACITY);
        let (event_tx, event_rx) = mpsc::sync_channel(EVENT_CAPACITY);
        let worker = thread::Builder::new()
            .name("whistle-scribe-inference".into())
            .spawn(move || run_actor(engine, command_rx, event_tx))
            .map_err(|error| Error::Thread(error.to_string()))?;

        Ok(Self {
            client: TranscriptionClient { tx: command_tx },
            events: event_rx,
            pending_events: VecDeque::new(),
            worker: Some(worker),
        })
    }

    /// Clones a handle for submitting input from another thread.
    pub fn client(&self) -> TranscriptionClient {
        self.client.clone()
    }

    /// Returns the next event without blocking, if one is ready.
    ///
    /// Returns `None` when the queue is currently empty or the stopped worker has no more events.
    pub fn try_recv_event(&mut self) -> Result<Option<TranscriptionEvent>> {
        if let Some(event) = self.pending_events.pop_front() {
            return Ok(Some(event));
        }
        match self.events.try_recv() {
            Ok(event) => Ok(Some(event)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) if self.worker.is_none() => Ok(None),
            Err(TryRecvError::Disconnected) => Err(Error::SessionStopped),
        }
    }

    /// Waits for the next event for at most `timeout`.
    ///
    /// Returns `None` on timeout or after the stopped worker's remaining events are drained.
    pub fn recv_event_timeout(&mut self, timeout: Duration) -> Result<Option<TranscriptionEvent>> {
        if let Some(event) = self.pending_events.pop_front() {
            return Ok(Some(event));
        }
        match self.events.recv_timeout(timeout) {
            Ok(event) => Ok(Some(event)),
            Err(RecvTimeoutError::Timeout) => Ok(None),
            Err(RecvTimeoutError::Disconnected) if self.worker.is_none() => Ok(None),
            Err(RecvTimeoutError::Disconnected) => Err(Error::SessionStopped),
        }
    }

    /// Stops the worker after all queued audio has been handled.
    ///
    /// Drain any remaining events after this call; queued event values remain available.
    pub fn shutdown(&mut self) -> Result<()> {
        if let Some(worker) = self.worker.take() {
            let mut shutdown_sent = false;
            while !shutdown_sent && !worker.is_finished() {
                self.collect_events();
                match self.client.tx.try_send(Command::Shutdown) {
                    Ok(()) => shutdown_sent = true,
                    Err(TrySendError::Full(_)) => thread::sleep(Duration::from_millis(2)),
                    Err(TrySendError::Disconnected(_)) => break,
                }
            }
            while !worker.is_finished() {
                self.collect_events();
                thread::sleep(Duration::from_millis(2));
            }
            self.collect_events();
            let worker_result = worker.join().map_err(|_| Error::ActorPanicked)?;
            worker_result?;
            if !shutdown_sent {
                return Err(Error::SessionStopped);
            }
        }
        Ok(())
    }

    /// Waits until all transcription commands submitted before this call have completed.
    ///
    /// Events produced while waiting are retained for subsequent event reads. This is useful
    /// when a caller stops one capture interval but keeps the session alive for another.
    pub fn flush(&mut self) -> Result<()> {
        let (response_tx, response_rx) = mpsc::channel();
        let mut command = Some(Command::Flush(response_tx));
        while let Some(pending) = command.take() {
            self.collect_events();
            match self.client.tx.try_send(pending) {
                Ok(()) => break,
                Err(TrySendError::Full(returned)) => {
                    command = Some(returned);
                    thread::sleep(Duration::from_millis(2));
                }
                Err(TrySendError::Disconnected(_)) => return Err(Error::SessionStopped),
            }
        }
        loop {
            self.collect_events();
            match response_rx.try_recv() {
                Ok(()) => break,
                Err(mpsc::TryRecvError::Empty) => thread::sleep(Duration::from_millis(2)),
                Err(mpsc::TryRecvError::Disconnected) => return Err(Error::SessionStopped),
            }
        }
        self.collect_events();
        Ok(())
    }

    fn collect_events(&mut self) {
        while let Ok(event) = self.events.try_recv() {
            self.pending_events.push_back(event);
        }
    }
}

enum InferenceEngine {
    Whistle(Whistle),
    #[cfg(feature = "phonon-25")]
    Phonon(phonon::engine::Engine),
}

fn load_whistle(weights: Weights, language: Option<Language>) -> Result<Whistle> {
    Whistle::builder(weights)
        .options(
            TranscribeOptions::new()
                .with_language(language.map(Language::cactus))
                .with_word_timestamps(true),
        )
        .build()
        .map_err(|error| Error::Model(error.to_string()))
}

#[cfg(feature = "phonon-25")]
fn load_phonon(path: Option<std::path::PathBuf>) -> Result<phonon::engine::Engine> {
    phonon::engine::init_threads(None);
    let path = phonon25_archive(path)?;
    let files =
        phonon::fermion::load_files(&path).map_err(|error| Error::Model(error.to_string()))?;
    phonon::engine::Engine::from_files(files, false, phonon::engine::Precision::F32)
        .map_err(|error| Error::Model(error.to_string()))
}

#[cfg(feature = "phonon-25")]
fn phonon25_archive(path: Option<std::path::PathBuf>) -> Result<std::path::PathBuf> {
    use sha2::Digest;
    use std::io::{Read, Write};

    const REPOSITORY: &str = "FermionResearch/Phonon-2.5";
    const ARCHIVE: &str = "phonon-2.5.bps.tar.zst";
    const REVISION: &str = "2af4bb8ccceb66a8ce06c4081bb968f1802c1e58";
    const EXPECTED_SHA256: &str =
        "1faa04053a472cabab3bc31d07f30c23f22906f71044ca10eb1f0de36d1f19a9";
    if let Some(path) = path {
        return Ok(path);
    }
    let base = std::env::var_os("XDG_CACHE_HOME")
        .map(std::path::PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| {
            std::env::var_os("HOME")
                .map(std::path::PathBuf::from)
                .map(|path| path.join(".cache"))
        })
        .ok_or_else(|| Error::Model("could not find a cache directory for Phonon-2.5".into()))?;
    let destination = base.join("phonon-rs").join("Phonon-2.5").join(ARCHIVE);
    if destination.is_file() {
        let cached_sha256 = sha256_file(&destination)?;
        if cached_sha256 == EXPECTED_SHA256 {
            return Ok(destination);
        }
        tracing::warn!(path = %destination.display(), "Cached Phonon-2.5 archive failed checksum; downloading a fresh copy");
        std::fs::remove_file(&destination).map_err(|error| Error::Model(error.to_string()))?;
    }
    let parent = destination
        .parent()
        .ok_or_else(|| Error::Model("invalid Phonon-2.5 cache path".into()))?;
    std::fs::create_dir_all(parent).map_err(|error| Error::Model(error.to_string()))?;

    let url = format!("https://huggingface.co/{REPOSITORY}/resolve/{REVISION}/{ARCHIVE}");
    tracing::info!(url = %url, path = %destination.display(), "Downloading Phonon-2.5 model archive");
    let response = ureq::get(&url)
        .call()
        .map_err(|error| Error::Model(format!("downloading {url}: {error}")))?;
    let expected_length = response
        .header("Content-Length")
        .and_then(|value| value.parse::<u64>().ok());
    let temporary = destination.with_extension(format!("zst.{}.part", std::process::id()));
    let mut file =
        std::fs::File::create(&temporary).map_err(|error| Error::Model(error.to_string()))?;
    let mut reader = response.into_reader();
    let mut checksum = sha2::Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    let (mut copied, mut reported) = (0u64, 0u64);
    loop {
        let count = reader
            .read(&mut buffer)
            .map_err(|error| Error::Model(format!("downloading Phonon-2.5 archive: {error}")))?;
        if count == 0 {
            break;
        }
        file.write_all(&buffer[..count])
            .map_err(|error| Error::Model(error.to_string()))?;
        checksum.update(&buffer[..count]);
        copied += count as u64;
        if copied - reported >= 16 * 1024 * 1024 {
            reported = copied;
            tracing::info!(
                downloaded_mib = copied / (1024 * 1024),
                total_mib = expected_length.map(|size| size / (1024 * 1024)),
                "Downloading Phonon-2.5 model archive"
            );
        }
    }
    file.flush()
        .map_err(|error| Error::Model(error.to_string()))?;
    drop(file);
    if let Some(expected) = expected_length.filter(|expected| *expected != copied) {
        let _ = std::fs::remove_file(&temporary);
        return Err(Error::Model(format!(
            "incomplete Phonon-2.5 download: received {copied} bytes, expected {expected}"
        )));
    }
    let actual_sha256 = checksum_hex(&checksum.finalize());
    if actual_sha256 != EXPECTED_SHA256 {
        let _ = std::fs::remove_file(&temporary);
        return Err(Error::Model(format!(
            "Phonon-2.5 archive checksum mismatch: expected {EXPECTED_SHA256}, got {actual_sha256}"
        )));
    }
    std::fs::rename(&temporary, &destination)
        .map_err(|error| Error::Model(format!("caching Phonon-2.5 archive: {error}")))?;
    tracing::info!(bytes = copied, path = %destination.display(), "Phonon-2.5 model archive downloaded");
    Ok(destination)
}

#[cfg(feature = "phonon-25")]
fn sha256_file(path: &std::path::Path) -> Result<String> {
    use sha2::Digest;
    use std::io::Read;
    let mut file = std::fs::File::open(path).map_err(|error| Error::Model(error.to_string()))?;
    let mut checksum = sha2::Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file
            .read(&mut buffer)
            .map_err(|error| Error::Model(error.to_string()))?;
        if count == 0 {
            break;
        }
        checksum.update(&buffer[..count]);
    }
    Ok(checksum_hex(&checksum.finalize()))
}

#[cfg(feature = "phonon-25")]
fn checksum_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

impl Drop for TranscriptionSession {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let mut shutdown_sent = false;
            while !shutdown_sent && !worker.is_finished() {
                while self.events.try_recv().is_ok() {}
                match self.client.tx.try_send(Command::Shutdown) {
                    Ok(()) => shutdown_sent = true,
                    Err(TrySendError::Full(_)) => thread::sleep(Duration::from_millis(2)),
                    Err(TrySendError::Disconnected(_)) => break,
                }
            }
            while !worker.is_finished() {
                while self.events.try_recv().is_ok() {}
                thread::sleep(Duration::from_millis(2));
            }
            match worker.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::error!(error = %error, "Transcription worker failed during drop")
                }
                Err(_) => tracing::error!("Transcription worker panicked during drop"),
            }
            if !shutdown_sent {
                tracing::warn!("Transcription worker stopped before shutdown was queued");
            }
        }
    }
}

impl TranscriptionClient {
    /// Starts a streaming utterance on a caller-named track.
    ///
    /// Whistle grants one incremental stream at a time. If the backend does not support
    /// incremental updates or its stream slot is busy, this handle buffers PCM and submits a
    /// complete batch when [`finish`](Self::finish) is called.
    pub fn begin_utterance(
        &self,
        track_id: impl Into<TrackId>,
        media_start_seconds: f64,
    ) -> Result<UtteranceStream> {
        let track_id = track_id.into();
        validate_track_and_time(&track_id, media_start_seconds)?;
        let id = NEXT_UTTERANCE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (response_tx, response_rx) = mpsc::channel();
        self.tx
            .send(Command::Start {
                id,
                track_id: track_id.clone(),
                start_seconds: media_start_seconds,
                response: response_tx,
            })
            .map_err(|_| Error::SessionStopped)?;
        let streaming = response_rx.recv().map_err(|_| Error::SessionStopped)?;
        Ok(UtteranceStream {
            tx: self.tx.clone(),
            id,
            track_id,
            start_seconds: media_start_seconds,
            streaming,
            finished: false,
            pcm: Vec::new(),
            pending: Vec::with_capacity(STREAM_PUSH_SAMPLES * 2),
        })
    }

    /// Submits one complete interleaved audio buffer for transcription.
    ///
    /// The buffer is downmixed and resampled to 16 kHz mono. The request is queued on the
    /// bounded worker channel and can block when the worker is busy; do not call this method
    /// from a real-time audio callback.
    pub fn transcribe(
        &self,
        track_id: impl Into<TrackId>,
        media_start_seconds: f64,
        media_end_seconds: f64,
        audio: AudioBuffer<'_>,
    ) -> Result<()> {
        let track_id = track_id.into();
        validate_interval(&track_id, media_start_seconds, media_end_seconds)?;
        let pcm = normalize_audio(audio)?;
        self.tx
            .send(Command::Batch {
                track_id,
                start_seconds: media_start_seconds,
                end_seconds: media_end_seconds,
                pcm,
            })
            .map_err(|_| Error::SessionStopped)
    }
}

impl UtteranceStream {
    /// Pushes 16 kHz mono `f32` samples into this utterance.
    ///
    /// Calls may block when the bounded worker queue is full. Call from an application worker,
    /// never directly from a device callback. Keep each utterance within
    /// [`MAX_UTTERANCE_SECONDS`].
    pub fn push_pcm_16khz_mono(&mut self, samples: &[f32]) -> Result<()> {
        if self.finished {
            return Err(Error::SessionStopped);
        }
        if samples.iter().any(|sample| !sample.is_finite()) {
            return Err(Error::InvalidAudio(
                "samples must contain only finite values".into(),
            ));
        }
        let max_samples = SAMPLE_RATE as usize * MAX_UTTERANCE_SECONDS as usize;
        if self.pcm.len().saturating_add(samples.len()) > max_samples {
            return Err(Error::InvalidAudio(format!(
                "one utterance cannot exceed {MAX_UTTERANCE_SECONDS} seconds"
            )));
        }
        self.pcm.extend_from_slice(samples);
        if self.streaming {
            self.pending.extend_from_slice(samples);
            while self.pending.len() >= STREAM_PUSH_SAMPLES {
                let chunk: Vec<f32> = self.pending.drain(..STREAM_PUSH_SAMPLES).collect();
                self.tx
                    .send(Command::Push {
                        id: self.id,
                        pcm: chunk,
                    })
                    .map_err(|_| Error::SessionStopped)?;
            }
        }
        Ok(())
    }

    /// Finalizes the utterance at the supplied media timestamp.
    pub fn finish(mut self, media_end_seconds: f64) -> Result<()> {
        validate_interval(&self.track_id, self.start_seconds, media_end_seconds)?;
        if self.streaming && !self.pending.is_empty() {
            self.tx
                .send(Command::Push {
                    id: self.id,
                    pcm: std::mem::take(&mut self.pending),
                })
                .map_err(|_| Error::SessionStopped)?;
        }
        let command = if self.streaming {
            Command::Finish {
                id: self.id,
                track_id: self.track_id.clone(),
                start_seconds: self.start_seconds,
                end_seconds: media_end_seconds,
                pcm: std::mem::take(&mut self.pcm),
            }
        } else {
            Command::Batch {
                track_id: self.track_id.clone(),
                start_seconds: self.start_seconds,
                end_seconds: media_end_seconds,
                pcm: std::mem::take(&mut self.pcm),
            }
        };
        self.tx.send(command).map_err(|_| Error::SessionStopped)?;
        self.finished = true;
        Ok(())
    }
}

impl Drop for UtteranceStream {
    fn drop(&mut self) {
        if !self.finished && self.streaming {
            let _ = self.tx.send(Command::Abort { id: self.id });
        }
    }
}

fn validate_track_and_time(track_id: &str, time: f64) -> Result<()> {
    if track_id.trim().is_empty() {
        return Err(Error::InvalidConfig("track ID cannot be empty".into()));
    }
    if !time.is_finite() || time < 0.0 {
        return Err(Error::InvalidTimestamp(
            "media time must be finite and non-negative".into(),
        ));
    }
    Ok(())
}

fn validate_interval(track_id: &str, start: f64, end: f64) -> Result<()> {
    validate_track_and_time(track_id, start)?;
    validate_track_and_time(track_id, end)?;
    if end < start {
        return Err(Error::InvalidTimestamp(
            "media end time precedes the utterance start".into(),
        ));
    }
    Ok(())
}

fn normalize_audio(audio: AudioBuffer<'_>) -> Result<Vec<f32>> {
    let format = audio.format();
    if format.sample_rate() as usize == SAMPLE_RATE as usize && format.channels() == 1 {
        return Ok(audio.samples().to_vec());
    }

    let channels = usize::from(format.channels());
    let mono: Vec<f32> = audio
        .samples()
        .chunks_exact(channels)
        .map(|frame| frame.iter().sum::<f32>() / channels as f32)
        .collect();
    let input_rate = format.sample_rate() as usize;
    if input_rate == SAMPLE_RATE as usize {
        return Ok(mono);
    }
    let chunk_size = (input_rate * 30 / 1000).max(1);
    let params = SincInterpolationParameters {
        sinc_len: 128,
        f_cutoff: 0.95,
        interpolation: SincInterpolationType::Linear,
        oversampling_factor: 128,
        window: WindowFunction::BlackmanHarris2,
    };
    let mut resampler = SincFixedIn::<f32>::new(
        SAMPLE_RATE as f64 / input_rate as f64,
        2.0,
        params,
        chunk_size,
        1,
    )
    .map_err(audio_error)?;
    let mut output =
        Vec::with_capacity(mono.len() * SAMPLE_RATE as usize / input_rate + chunk_size);
    let mut position = 0;
    while position + chunk_size <= mono.len() {
        let chunk = &mono[position..position + chunk_size];
        let output_channels = resampler.process(&[chunk], None).map_err(audio_error)?;
        let output_channel = output_channels
            .into_iter()
            .next()
            .ok_or_else(|| Error::InvalidAudio("resampler returned no output channel".into()))?;
        output.extend(output_channel);
        position += chunk_size;
    }
    if position < mono.len() {
        let tail = &mono[position..];
        let output_channels = resampler
            .process_partial(Some(&[tail]), None)
            .map_err(audio_error)?;
        let output_channel = output_channels
            .into_iter()
            .next()
            .ok_or_else(|| Error::InvalidAudio("resampler returned no output channel".into()))?;
        output.extend(output_channel);
    }
    let wanted = mono.len() * SAMPLE_RATE as usize / input_rate;
    output.truncate(wanted);
    Ok(output)
}

static NEXT_UTTERANCE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn run_actor(
    engine: InferenceEngine,
    commands: Receiver<Command>,
    events: SyncSender<TranscriptionEvent>,
) -> Result<()> {
    match engine {
        InferenceEngine::Whistle(whistle) => run_whistle_actor(whistle, commands, events),
        #[cfg(feature = "phonon-25")]
        InferenceEngine::Phonon(phonon) => run_phonon_actor(phonon, commands, events),
    }
}

fn run_whistle_actor(
    whistle: Whistle,
    commands: Receiver<Command>,
    events: SyncSender<TranscriptionEvent>,
) -> Result<()> {
    let mut engine = Box::new(whistle);
    let mut pending_batches = Vec::new();
    while let Ok(command) = commands.recv() {
        match command {
            Command::Flush(response) => {
                let _ = response.send(());
            }
            Command::Shutdown => break,
            Command::Batch {
                track_id,
                start_seconds,
                end_seconds,
                pcm,
            } => process_batch(
                &mut engine,
                track_id,
                start_seconds,
                end_seconds,
                &pcm,
                &events,
            ),
            Command::Start {
                id,
                track_id,
                start_seconds,
                response,
            } => {
                let mut stream = match engine.stream() {
                    Ok(stream) => Some(stream),
                    Err(error) => {
                        let _ = response.send(false);
                        tracing::warn!(error = %error, "Failed to open Whistle stream");
                        continue;
                    }
                };
                let _ = response.send(true);
                let mut committed_len = 0;
                let mut finished_utterance = None;
                let mut pending_flushes = Vec::new();
                loop {
                    match commands.recv() {
                        Ok(Command::Push { id: push_id, pcm }) if push_id == id => {
                            if let Some(active_stream) = stream.as_mut() {
                                match active_stream.push(&pcm) {
                                    Ok(update) => {
                                        if update.text().len() > committed_len {
                                            if let Some(delta) = update.text().get(committed_len..)
                                            {
                                                if !delta.trim().is_empty() {
                                                    let _ = events.send(
                                                        TranscriptionEvent::Committed {
                                                            track_id: track_id.clone(),
                                                            media_start_seconds: start_seconds,
                                                            text: delta.trim().to_owned(),
                                                        },
                                                    );
                                                }
                                            }
                                            committed_len = update.text().len();
                                        }
                                        if !update.pending().trim().is_empty() {
                                            let _ = events.send(TranscriptionEvent::Partial {
                                                track_id: track_id.clone(),
                                                media_start_seconds: start_seconds,
                                                text: update.pending().trim().to_owned(),
                                            });
                                        }
                                    }
                                    Err(error) => {
                                        tracing::warn!(error = %error, "Whistle stream.push failed")
                                    }
                                }
                            }
                        }
                        Ok(Command::Finish {
                            id: finish_id,
                            track_id: finish_track,
                            start_seconds: finish_start,
                            end_seconds,
                            pcm,
                        }) if finish_id == id => {
                            if let Some(active_stream) = stream.take() {
                                match active_stream.finish() {
                                    Ok(update) if update.text().len() > committed_len => {
                                        if let Some(delta) = update.text().get(committed_len..) {
                                            if !delta.trim().is_empty() {
                                                let _ =
                                                    events.send(TranscriptionEvent::Committed {
                                                        track_id: track_id.clone(),
                                                        media_start_seconds: start_seconds,
                                                        text: delta.trim().to_owned(),
                                                    });
                                            }
                                        }
                                    }
                                    Ok(_) => {}
                                    Err(error) => {
                                        tracing::warn!(error = %error, "Whistle stream.finish failed")
                                    }
                                }
                            }
                            finished_utterance =
                                Some((finish_track, finish_start, end_seconds, pcm));
                            break;
                        }
                        Ok(batch @ Command::Batch { .. }) => {
                            if pending_batches.len() < MAX_PENDING_BATCHES {
                                pending_batches.push(batch);
                            } else if let Command::Batch { track_id, .. } = batch {
                                let _ = events.send(TranscriptionEvent::Error {
                                    track_id,
                                    message: "too many queued utterances while a stream was active"
                                        .into(),
                                });
                            }
                        }
                        Ok(Command::Start { response, .. }) => {
                            let _ = response.send(false);
                        }
                        Ok(Command::Flush(response)) => pending_flushes.push(response),
                        Ok(Command::Abort { id: abort_id }) if abort_id == id => {
                            stream.take();
                            break;
                        }
                        Ok(Command::Shutdown) | Err(_) => {
                            drop(stream);
                            return Ok(());
                        }
                        Ok(
                            Command::Push { .. } | Command::Finish { .. } | Command::Abort { .. },
                        ) => {}
                    }
                }
                drop(stream);
                if let Some((track_id, start_seconds, end_seconds, pcm)) = finished_utterance {
                    process_batch(
                        &mut engine,
                        track_id,
                        start_seconds,
                        end_seconds,
                        &pcm,
                        &events,
                    );
                }
                for batch in pending_batches.drain(..) {
                    if let Command::Batch {
                        track_id,
                        start_seconds,
                        end_seconds,
                        pcm,
                    } = batch
                    {
                        process_batch(
                            &mut engine,
                            track_id,
                            start_seconds,
                            end_seconds,
                            &pcm,
                            &events,
                        );
                    }
                }
                for response in pending_flushes {
                    let _ = response.send(());
                }
            }
            Command::Push { .. } | Command::Finish { .. } | Command::Abort { .. } => {}
        }
    }
    Ok(())
}

#[cfg(feature = "phonon-25")]
fn run_phonon_actor(
    engine: phonon::engine::Engine,
    commands: Receiver<Command>,
    events: SyncSender<TranscriptionEvent>,
) -> Result<()> {
    while let Ok(command) = commands.recv() {
        match command {
            Command::Flush(response) => {
                let _ = response.send(());
            }
            Command::Shutdown => break,
            Command::Start { response, .. } => {
                let _ = response.send(false);
            }
            Command::Batch {
                track_id,
                start_seconds,
                end_seconds,
                pcm,
            } => {
                process_phonon_batch(&engine, track_id, start_seconds, end_seconds, &pcm, &events);
            }
            Command::Finish {
                track_id,
                start_seconds,
                end_seconds,
                pcm,
                ..
            } => {
                process_phonon_batch(&engine, track_id, start_seconds, end_seconds, &pcm, &events);
            }
            Command::Push { .. } | Command::Abort { .. } => {}
        }
    }
    Ok(())
}

#[cfg(feature = "phonon-25")]
fn process_phonon_batch(
    engine: &phonon::engine::Engine,
    track_id: TrackId,
    start_seconds: f64,
    end_seconds: f64,
    pcm: &[f32],
    events: &SyncSender<TranscriptionEvent>,
) {
    match engine.transcribe(pcm, MAX_UTTERANCE_SECONDS as f32) {
        Ok(words) => {
            let words: Vec<WordTiming> = words
                .into_iter()
                .map(|word| {
                    let start = f64::from(word.start);
                    let end = f64::from(word.end);
                    WordTiming {
                        word: word.word,
                        utterance_start_seconds: start,
                        utterance_end_seconds: end,
                        media_start_seconds: start_seconds + start,
                        media_end_seconds: start_seconds + end,
                    }
                })
                .collect();
            let text = words
                .iter()
                .map(|word| word.word.as_str())
                .collect::<Vec<_>>()
                .join(" ");
            let _ = events.send(TranscriptionEvent::Final(TranscriptRecord {
                track_id,
                language: "und".into(),
                media_start_seconds: start_seconds,
                media_end_seconds: end_seconds,
                completed_at_utc: Utc::now(),
                text,
                words,
            }));
        }
        Err(error) => {
            let _ = events.send(TranscriptionEvent::Error {
                track_id,
                message: error.to_string(),
            });
        }
    }
}

fn audio_error(error: impl Display) -> Error {
    Error::AudioProcessing(error.to_string())
}

fn process_batch(
    whistle: &mut Whistle,
    track_id: TrackId,
    start_seconds: f64,
    end_seconds: f64,
    pcm: &[f32],
    events: &SyncSender<TranscriptionEvent>,
) {
    match whistle.transcribe(pcm) {
        Ok(result) => {
            let words = result
                .words()
                .iter()
                .map(|word| {
                    let start = f64::from(word.start());
                    let end = f64::from(word.end());
                    WordTiming {
                        word: word.word().to_owned(),
                        utterance_start_seconds: start,
                        utterance_end_seconds: end,
                        media_start_seconds: start_seconds + start,
                        media_end_seconds: start_seconds + end,
                    }
                })
                .collect();
            let record = TranscriptRecord {
                track_id,
                language: result.language_code().to_owned(),
                media_start_seconds: start_seconds,
                media_end_seconds: end_seconds,
                completed_at_utc: Utc::now(),
                text: result.text().trim().to_owned(),
                words,
            };
            let _ = events.send(TranscriptionEvent::Final(record));
        }
        Err(error) => {
            let _ = events.send(TranscriptionEvent::Error {
                track_id,
                message: error.to_string(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_one_second_of_48khz_audio_to_16khz() {
        let input = vec![0.25; 48_000];
        let format = crate::AudioFormat::new(48_000, 1).expect("valid format");
        let audio = AudioBuffer::new(format, &input).expect("valid audio");

        let output = normalize_audio(audio).expect("resampling succeeds");

        assert_eq!(output.len(), SAMPLE_RATE as usize);
        assert!(output.iter().any(|sample| sample.abs() > 0.01));
    }

    #[test]
    fn downmixes_stereo_on_the_16khz_fast_path() {
        let input = vec![0.2, 0.4, -0.5, 0.1];
        let format = crate::AudioFormat::new(SAMPLE_RATE, 2).expect("valid format");
        let audio = AudioBuffer::new(format, &input).expect("valid audio");

        let output = normalize_audio(audio).expect("downmix succeeds");

        assert_eq!(output, [0.3, -0.2]);
    }
}
