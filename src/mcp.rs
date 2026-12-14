use anyhow::{anyhow, Context, Result};
use rmcp::{
    handler::server::{tool::ToolRouter, wrapper::Parameters},
    model::{CallToolResult, Implementation, ServerCapabilities, ServerConfig},
    schemars::JsonSchema,
    tool, tool_handler, tool_router,
    transport::stdio,
    ErrorData as McpError, ServerHandler, ServiceExt,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::mpsc::{self, Receiver, Sender},
    thread,
    time::Duration,
};
use whistle_scribe_core::{
    Language, ModelSource, SessionConfig, TranscriptRecord, TranscriptionEvent,
};

use bt_whistle_scribe::{CaptureConfig, CaptureInfo, CaptureManager};

const EVENT_RETENTION: usize = 10_000;
const DEFAULT_PAGE_SIZE: usize = 100;
const MAX_PAGE_SIZE: usize = 500;
const CAPTURE_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Configuration passed to the stdio MCP server from the command line.
pub(crate) struct McpOptions {
    pub(crate) weights: Option<PathBuf>,
    pub(crate) model: super::ModelChoice,
    pub(crate) phonon_model: Option<PathBuf>,
    pub(crate) language: Option<Language>,
    pub(crate) capture_remote: bool,
    pub(crate) microphone_name: Option<String>,
    pub(crate) vad_threshold: f32,
}

/// Starts the MCP server over standard input and standard output.
pub(crate) async fn run_stdio(options: McpOptions) -> Result<()> {
    let controller = CaptureController::start(options)?;
    let server_result = match McpService::new(controller.clone()).serve(stdio()).await {
        Ok(service) => service
            .waiting()
            .await
            .context("MCP server stopped unexpectedly")
            .map(|_| ()),
        Err(error) => Err(error).context("failed to start stdio MCP server"),
    };
    let shutdown_result = controller.shutdown().await;
    server_result?;
    shutdown_result
}

#[derive(Clone)]
struct McpService {
    controller: CaptureController,
    tool_router: ToolRouter<Self>,
}

impl McpService {
    fn new(controller: CaptureController) -> Self {
        Self {
            controller,
            tool_router: Self::tool_router(),
        }
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
struct StartRecordingParams {
    /// Capture Mac system playback in addition to the microphone. Defaults to true.
    capture_remote: Option<bool>,
    /// Optional case-insensitive substring used to select the microphone.
    microphone_name: Option<String>,
    /// RMS voice activity threshold; defaults to 0.012.
    vad_threshold: Option<f32>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct GetTranscriptsParams {
    /// Return events with cursor values greater than this value. Omit to begin at the oldest retained event.
    cursor: Option<u64>,
    /// Maximum number of events to return, from 1 to 500. Defaults to 100.
    limit: Option<usize>,
}

#[tool_router]
impl McpService {
    #[tool(
        description = "Start live microphone and optional Mac system-audio capture. MCP mode does not write audio files."
    )]
    async fn start_recording(
        &self,
        Parameters(params): Parameters<StartRecordingParams>,
    ) -> std::result::Result<CallToolResult, McpError> {
        let capture_remote = params
            .capture_remote
            .unwrap_or(self.controller.options.capture_remote);
        let microphone_name = params
            .microphone_name
            .or_else(|| self.controller.options.microphone_name.clone());
        let vad_threshold = params
            .vad_threshold
            .unwrap_or(self.controller.options.vad_threshold);
        match self
            .controller
            .call(|response| Command::Start {
                capture_remote,
                microphone_name,
                vad_threshold,
                response,
            })
            .await
        {
            Ok(value) => Ok(json_result(value)),
            Err(error) => Ok(tool_error(error)),
        }
    }

    #[tool(
        description = "Return whether recording is active, selected device details, and the latest transcript cursor."
    )]
    async fn status(&self) -> std::result::Result<CallToolResult, McpError> {
        match self
            .controller
            .call(|response| Command::Status { response })
            .await
        {
            Ok(value) => Ok(json_result(value)),
            Err(error) => Ok(tool_error(error)),
        }
    }

    #[tool(
        description = "Retrieve transcript events after a cursor. Save the returned next_cursor and pass it on the next call. Events are retained in a bounded in-memory history; the response indicates when earlier events have expired."
    )]
    async fn get_transcripts(
        &self,
        Parameters(params): Parameters<GetTranscriptsParams>,
    ) -> std::result::Result<CallToolResult, McpError> {
        let cursor = params.cursor;
        let limit = params.limit.unwrap_or(DEFAULT_PAGE_SIZE);
        if !(1..=MAX_PAGE_SIZE).contains(&limit) {
            return Ok(tool_error(format!(
                "limit must be between 1 and {MAX_PAGE_SIZE}"
            )));
        }
        match self
            .controller
            .call(|response| Command::GetTranscripts {
                cursor,
                limit,
                response,
            })
            .await
        {
            Ok(value) => Ok(json_result(value)),
            Err(error) => Ok(tool_error(error)),
        }
    }

    #[tool(
        description = "Stop recording, flush buffered audio and transcription, and return the final transcript cursor. The MCP server remains available for another recording."
    )]
    async fn stop_recording(&self) -> std::result::Result<CallToolResult, McpError> {
        match self
            .controller
            .call(|response| Command::Stop { response })
            .await
        {
            Ok(value) => Ok(json_result(value)),
            Err(error) => Ok(tool_error(error)),
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for McpService {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                "bt-whistle-scribe",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(
                "Use start_recording, status, get_transcripts, and stop_recording to manage local meeting audio capture.",
            )
    }
}

#[derive(Clone)]
struct CaptureController {
    sender: Sender<Command>,
    options: std::sync::Arc<McpOptions>,
}

impl CaptureController {
    fn start(options: McpOptions) -> Result<Self> {
        let options = std::sync::Arc::new(options);
        let worker_options = std::sync::Arc::clone(&options);
        let (sender, receiver) = mpsc::channel();
        thread::Builder::new()
            .name("mcp-capture-control".into())
            .spawn(move || capture_control_loop(receiver, worker_options))
            .context("failed to start capture-control thread")?;
        Ok(Self { sender, options })
    }

    async fn call<F>(&self, build_command: F) -> Result<Value>
    where
        F: FnOnce(Sender<std::result::Result<Value, String>>) -> Command,
    {
        let (response_tx, response_rx) = mpsc::channel();
        self.sender
            .send(build_command(response_tx))
            .map_err(|_| anyhow!("capture-control thread has stopped"))?;
        tokio::task::spawn_blocking(move || response_rx.recv())
            .await
            .context("capture-control response task failed")?
            .map_err(|_| anyhow!("capture-control thread dropped its response"))?
            .map_err(|error| anyhow!("{error}"))
    }

    async fn shutdown(&self) -> Result<()> {
        let (response_tx, response_rx) = mpsc::channel();
        self.sender
            .send(Command::Shutdown {
                response: response_tx,
            })
            .map_err(|_| anyhow!("capture-control thread has stopped"))?;
        tokio::task::spawn_blocking(move || response_rx.recv())
            .await
            .context("capture shutdown task failed")?
            .map_err(|_| anyhow!("capture-control thread dropped its shutdown response"))?
            .map_err(|error| anyhow!("{error}"))
    }
}

enum Command {
    Start {
        capture_remote: bool,
        microphone_name: Option<String>,
        vad_threshold: f32,
        response: Sender<std::result::Result<Value, String>>,
    },
    Status {
        response: Sender<std::result::Result<Value, String>>,
    },
    GetTranscripts {
        cursor: Option<u64>,
        limit: usize,
        response: Sender<std::result::Result<Value, String>>,
    },
    Stop {
        response: Sender<std::result::Result<Value, String>>,
    },
    Shutdown {
        response: Sender<std::result::Result<(), String>>,
    },
}

struct TranscriptEntry {
    cursor: u64,
    event: Value,
}

fn capture_control_loop(receiver: Receiver<Command>, options: std::sync::Arc<McpOptions>) {
    let mut manager: Option<CaptureManager> = None;
    let mut capture_info: Option<CaptureInfo> = None;
    let mut events = VecDeque::new();
    let mut next_cursor = 1_u64;

    loop {
        if let Some(manager) = manager.as_mut() {
            collect_transcripts(manager, &mut events, &mut next_cursor);
        }

        match receiver.recv_timeout(CAPTURE_POLL_INTERVAL) {
            Ok(Command::Start {
                capture_remote,
                microphone_name,
                vad_threshold,
                response,
            }) => {
                let result = start_recording(
                    &mut manager,
                    &mut capture_info,
                    &options,
                    capture_remote,
                    microphone_name,
                    vad_threshold,
                );
                let _ = response.send(result);
            }
            Ok(Command::Status { response }) => {
                let _ = response.send(Ok(status_value(
                    manager.as_ref(),
                    capture_info.as_ref(),
                    next_cursor.saturating_sub(1),
                    events.front().map_or(next_cursor, |entry| entry.cursor),
                )));
            }
            Ok(Command::GetTranscripts {
                cursor,
                limit,
                response,
            }) => {
                let result = get_transcripts(&events, next_cursor, cursor, limit);
                let _ = response.send(result);
            }
            Ok(Command::Stop { response }) => {
                let result = stop_recording(manager.as_mut(), &mut events, &mut next_cursor);
                let _ = response.send(result);
            }
            Ok(Command::Shutdown { response }) => {
                let result = manager
                    .as_mut()
                    .map(CaptureManager::shutdown)
                    .transpose()
                    .map(|_| ())
                    .map_err(|error| format!("capture shutdown failed: {error:#}"));
                if let Some(manager) = manager.as_mut() {
                    collect_transcripts(manager, &mut events, &mut next_cursor);
                }
                let _ = response.send(result);
                break;
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
}

fn start_recording(
    manager: &mut Option<CaptureManager>,
    capture_info: &mut Option<CaptureInfo>,
    options: &McpOptions,
    capture_remote: bool,
    microphone_name: Option<String>,
    vad_threshold: f32,
) -> std::result::Result<Value, String> {
    if manager.as_ref().is_some_and(CaptureManager::is_recording) {
        return Err("recording is already active".into());
    }
    if manager.is_none() {
        let model_source = match options.model {
            super::ModelChoice::Whistle => options
                .weights
                .clone()
                .map_or(ModelSource::DownloadIfMissing, ModelSource::Local),
            super::ModelChoice::Phonon25 => options.phonon_model.clone().map_or(
                ModelSource::Phonon25DownloadIfMissing,
                ModelSource::Phonon25Local,
            ),
        };
        let mut session_config = SessionConfig::builder().model_source(model_source);
        if let Some(language) = options.language {
            if options.model == super::ModelChoice::Phonon25 {
                return Err(
                    "--lang is not supported by Phonon-2.5 (it detects language automatically)"
                        .into(),
                );
            }
            session_config = session_config.language(language);
        }
        let session_config = session_config
            .build()
            .map_err(|error| format!("invalid transcription configuration: {error}"))?;
        *manager = Some(
            CaptureManager::new(session_config)
                .map_err(|error| format!("could not load transcription model: {error:#}"))?,
        );
    }

    let config = CaptureConfig {
        output_directory: PathBuf::from("recordings/mcp"),
        save_wav: false,
        capture_remote,
        microphone_name,
        vad_threshold,
    };
    let manager = manager
        .as_mut()
        .ok_or_else(|| "capture manager was not initialized".to_owned())?;
    let info = manager
        .start_recording(config)
        .map_err(|error| format!("could not start recording: {error:#}"))?;
    let value = capture_info_value(&info);
    *capture_info = Some(info);
    Ok(json!({
        "state": "recording",
        "capture": value,
        "audio_saved": false
    }))
}

fn status_value(
    manager: Option<&CaptureManager>,
    capture_info: Option<&CaptureInfo>,
    latest_cursor: u64,
    oldest_cursor: u64,
) -> Value {
    let recording = manager.is_some_and(CaptureManager::is_recording);
    json!({
        "state": if recording { "recording" } else { "idle" },
        "capture": capture_info.map(capture_info_value),
        "latest_cursor": latest_cursor,
        "oldest_cursor": oldest_cursor
    })
}

fn capture_info_value(info: &CaptureInfo) -> Value {
    json!({
        "microphone_name": info.microphone_name,
        "microphone_sample_rate": info.microphone_sample_rate,
        "microphone_channels": info.microphone_channels,
        "remote_sample_rate": info.remote_sample_rate
    })
}

fn stop_recording(
    manager: Option<&mut CaptureManager>,
    events: &mut VecDeque<TranscriptEntry>,
    next_cursor: &mut u64,
) -> std::result::Result<Value, String> {
    if let Some(manager) = manager {
        let stop_result = manager
            .stop_recording()
            .map_err(|error| format!("could not stop recording cleanly: {error:#}"));
        collect_transcripts(manager, events, next_cursor);
        stop_result?;
    }
    Ok(json!({
        "state": "idle",
        "latest_cursor": next_cursor.saturating_sub(1)
    }))
}

fn collect_transcripts(
    manager: &mut CaptureManager,
    events: &mut VecDeque<TranscriptEntry>,
    next_cursor: &mut u64,
) {
    loop {
        match manager.try_recv_event() {
            Ok(Some(event)) => {
                if events.len() == EVENT_RETENTION {
                    events.pop_front();
                }
                events.push_back(TranscriptEntry {
                    cursor: *next_cursor,
                    event: event_value(event),
                });
                *next_cursor = next_cursor.saturating_add(1);
            }
            Ok(None) => break,
            Err(error) => {
                tracing::error!(error = %error, "Failed to drain transcript event");
                break;
            }
        }
    }
}

fn event_value(event: TranscriptionEvent) -> Value {
    match event {
        TranscriptionEvent::Committed {
            track_id,
            media_start_seconds,
            text,
        } => json!({
            "kind": "committed",
            "track_id": track_id,
            "media_start_seconds": media_start_seconds,
            "text": text
        }),
        TranscriptionEvent::Partial {
            track_id,
            media_start_seconds,
            text,
        } => json!({
            "kind": "partial",
            "track_id": track_id,
            "media_start_seconds": media_start_seconds,
            "text": text
        }),
        TranscriptionEvent::Final(TranscriptRecord {
            track_id,
            language,
            media_start_seconds,
            media_end_seconds,
            completed_at_utc,
            text,
            words,
        }) => json!({
            "kind": "final",
            "track_id": track_id,
            "language": language,
            "media_start_seconds": media_start_seconds,
            "media_end_seconds": media_end_seconds,
            "completed_at_utc": completed_at_utc,
            "text": text,
            "words": words
        }),
        TranscriptionEvent::Error { track_id, message } => json!({
            "kind": "error",
            "track_id": track_id,
            "message": message
        }),
    }
}

fn get_transcripts(
    events: &VecDeque<TranscriptEntry>,
    next_cursor: u64,
    cursor: Option<u64>,
    limit: usize,
) -> std::result::Result<Value, String> {
    let requested_cursor = cursor.unwrap_or_else(|| {
        events
            .front()
            .map_or(next_cursor.saturating_sub(1), |entry| {
                entry.cursor.saturating_sub(1)
            })
    });
    let latest_cursor = next_cursor.saturating_sub(1);
    if requested_cursor > latest_cursor {
        return Err(format!(
            "cursor {requested_cursor} is ahead of the latest cursor {latest_cursor}"
        ));
    }

    let oldest_cursor = events.front().map_or(next_cursor, |entry| entry.cursor);
    let truncated = requested_cursor.saturating_add(1) < oldest_cursor;
    let selected: Vec<_> = events
        .iter()
        .filter(|entry| entry.cursor > requested_cursor)
        .take(limit)
        .map(|entry| json!({ "cursor": entry.cursor, "event": entry.event }))
        .collect();
    let next_page_cursor = selected
        .last()
        .and_then(|entry| entry.get("cursor"))
        .and_then(Value::as_u64)
        .unwrap_or(requested_cursor);
    Ok(json!({
        "events": selected,
        "next_cursor": next_page_cursor,
        "latest_cursor": latest_cursor,
        "oldest_cursor": oldest_cursor,
        "truncated": truncated
    }))
}

fn json_result(value: Value) -> CallToolResult {
    CallToolResult::structured(value)
}

fn tool_error(message: impl std::fmt::Display) -> CallToolResult {
    CallToolResult::structured_error(json!({ "error": message.to_string() }))
}
