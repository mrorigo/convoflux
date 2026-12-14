# convoflux beta

## Keep your agent in the loop on calls

Capture your microphone and Mac playback as separate channels, then transcribe both locally with your choice of Whistle or Phonon-2.5. `LOCAL` is your microphone; `REMOTE` is system playback. The resulting timestamped transcripts and subtitles keep an agent in the loop and can also feed meeting notes or video tools.

In its normal CLI mode, the binary saves files locally for an agent or automation to consume. In `--mcp` mode, an agent can control capture and receive transcript events over stdio MCP; raw audio is not sent to the agent. Rust developers can also use the library API to receive transcript events directly.

For direct agent control, launch the binary with `--mcp` to expose a stdio MCP server with tools to start capture, check status, page through transcript events by cursor, and stop capture. MCP mode returns transcript data directly and does not write audio or transcript files.

Transcription runs on your Mac. The first run downloads model weights and needs internet access. Audio recordings and transcripts stay local unless you choose to share or process them elsewhere.

## Install the beta

Use an Apple Silicon Mac running macOS 14.2 or later. Rust and Cargo are not required to run a release binary. Download the latest release from [GitHub Releases](https://github.com/mrorigo/convoflux/releases), or use Terminal:

```sh
curl -L -o convoflux-macos-arm64.tar.gz \
  https://github.com/mrorigo/convoflux/releases/latest/download/convoflux-macos-arm64.tar.gz
curl -L -o convoflux-macos-arm64.tar.gz.sha256 \
  https://github.com/mrorigo/convoflux/releases/latest/download/convoflux-macos-arm64.tar.gz.sha256
shasum -a 256 -c convoflux-macos-arm64.tar.gz.sha256
tar -xzf convoflux-macos-arm64.tar.gz
cd convoflux-macos-arm64
```

Run the beta from **Terminal.app**. When prompted, allow microphone access. For system playback capture, also allow **Screen & System Audio Recording**. If a prompt was dismissed, check **System Settings → Privacy & Security → Microphone** and **Screen & System Audio Recording**, then relaunch.

The beta binary is not signed or notarized yet, so macOS may show a security warning. Only run a binary you downloaded from the project’s GitHub Releases page and trust.

## Run the smoke tests

**1. Microphone only**

```sh
./convoflux --no-remote-tap --lang en
```

Wait for `[READY]`. Speak a few English sentences, pause between them, and look for `[LOCAL]` text. After each pause, check that the final summary includes word times. Press Ctrl+C and wait for `[DONE]`.

**2. Microphone and system playback**

```sh
./convoflux --lang en
```

Once you see `[READY]`, speak a sentence, pause, then play a separate spoken clip on the Mac. Use headphones if available so the mic doesn't also pick up the clip. Check for your speech under `[LOCAL]` and playback under `[REMOTE]`. Try overlapping them once and check that both utterances appear in the final transcript. Stop with Ctrl+C and confirm the output files open.

## Useful options

| Option | What it does |
| --- | --- |
| `--lang en` | Pins English for Whistle. Whistle accepts one language per run: `en`, `de`, `fr`, `es`, `it`, `nl`, or `pl`. |
| `--mic-name MacBook` | Selects the first microphone whose name contains `MacBook`. |
| `--show-partials` | Shows tentative streaming text alongside settled `[COMMIT]` text (Whistle only). |
| `--mcp` | Runs a stdio MCP server with recording lifecycle and transcript retrieval tools. |
| `--out-dir PATH` | Changes the output root from `recordings/`. |
| `--save wav,jsonl,vtt,srt` | Selects files to save. This is the default and preserves all outputs. Use a subset such as `--save jsonl,vtt`, or `--save none` to save no files. |
| `--weights PATH` | Uses an existing local `whistle.cact` file. |
| `--model whistle\|phonon25` | Selects the backend. Whistle is the default; Phonon-2.5 is experimental and emits final utterance transcripts. |
| `--phonon-model PATH` | Uses a local Phonon-2.5 `.tar.zst` archive instead of downloading it on first use. |

## Check the recording

The console prints the session directory, usually `recordings/session_YYYYMMDD_HHMMSS/`.

- `local_mic.wav` contains microphone audio when WAV output is enabled.
- `remote_tap.wav` contains system playback and is created when the tap is enabled.
- `transcript.jsonl` contains one JSON record per finalized utterance, with the source, language, text, and word times relative to the utterance and the session.
- `<track>.vtt` and `<track>.srt` contain phrase-level subtitle cues for each track (for example `local.vtt` and `remote.srt`). Cue times use the session media timeline. Separate files preserve overlapping local and remote speech; JSONL retains word-level times.

The WAVs, when enabled, are 16 kHz, 16-bit mono. Use test speech you have permission to record. Recordings and transcripts may contain private content. Review them before sharing.

## Build an agent integration

There are two Rust APIs, depending on who owns audio capture:

- [`convoflux`](#capture-mac-audio-and-transcribe) captures the Mac microphone and optional system playback, then emits typed transcript events. This capture API is currently macOS-only and is not published to crates.io.
- [`convoflux-core`](crates/convoflux-core/README.md) accepts caller-provided audio and emits the same event types. Use it when your application already owns audio capture, for example from a video or meeting pipeline.

### Connect an MCP client

Configure your MCP client to launch the release binary as a stdio server. For clients that use the `mcpServers` configuration shape:

```json
{
  "mcpServers": {
    "convoflux": {
      "command": "/absolute/path/to/convoflux",
      "args": ["--mcp", "--lang", "en"]
    }
  }
}
```

Omit `--lang en` to allow automatic language detection. Add `--weights /path/to/whistle.cact` to use local Whistle model weights. To try the multilingual Phonon-2.5 backend, run `convoflux --model phonon25`; it supports Swedish and 24 other languages, detects the language automatically, and downloads the model archive on first use. The Rust backend currently uses Candle on CPU, emits only finalized utterances (no interim partials), and reports `und` for transcript language because its API does not expose a detected language. `--lang` and `--weights` apply only to Whistle. Phonon-2.5 weights are distributed under CC BY 4.0; see the [model card](https://huggingface.co/FermionResearch/Phonon-2.5) for attribution and license terms.

The MCP `start_recording` tool captures both the microphone and system playback by default; pass `{"capture_remote": false}` to capture only the microphone. MCP uses the same `--model` and model path options as the CLI. CLI defaults can also be set with `--no-remote-tap`, `--mic-name`, and `--vad-threshold`.

Use the `status` tool to check capture state. `get_transcripts` returns committed, partial, final, and error events with monotonically increasing cursors. Pass its `next_cursor` on the next call to retrieve only newer events. The server retains the most recent 10,000 events in memory; a `truncated` response means the requested cursor predates retained history. Call `stop_recording` to flush audio and final transcripts before ending capture. Starting capture may take time while the selected model loads and macOS initializes audio devices. Grant microphone permission to the MCP host and Screen & System Audio Recording permission when capturing system playback.

### Capture Mac audio and transcribe

Add the repository as a path dependency:

```toml
[dependencies]
convoflux = { path = "../convoflux" }
convoflux-core = { path = "../convoflux/crates/convoflux-core", features = ["phonon-25"] }
```

Then start a manager, drain its event queue continuously, and stop it from your application's control flow:

```rust,no_run
use std::{path::PathBuf, time::Duration};
use convoflux::{CaptureConfig, CaptureManager};
use convoflux_core::{ModelSource, SessionConfig, TranscriptionEvent};

let session = SessionConfig::builder()
    .model_source(ModelSource::DownloadIfMissing)
    .build()?;
let mut capture = CaptureManager::new(session)?;
capture.start_recording(CaptureConfig {
    output_directory: PathBuf::from("recordings/meeting"),
    save_wav: false,
    capture_remote: true,
    microphone_name: None,
    vad_threshold: 0.012,
})?;

for _ in 0..300 {
    if let Some(event) = capture.recv_event_timeout(Duration::from_millis(100))? {
        if let TranscriptionEvent::Final(record) = event {
            println!("[{}] {}", record.track_id, record.text);
        }
    }
}
capture.stop_recording()?;
capture.shutdown()?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

Use `capture.stop_handle()?.request_stop()` from a signal handler or another thread, then call `stop_recording()` on the control thread to drain audio and transcription work. Drain transcript events during long sessions to avoid backpressure. The audio callbacks do not perform transcription or file I/O.

### Transcribe application-provided audio

Use [`convoflux-core`](crates/convoflux-core/README.md), the capture-independent library. It accepts caller-provided audio, serializes work through one selected transcription engine, and emits typed transcript events with track IDs and media timestamps. It does not open audio devices or write files, so your application can connect its own meeting, video, or agent pipeline.

Start with the [crate API guide](crates/convoflux-core/README.md) and public types in [`crates/convoflux-core/src/lib.rs`](crates/convoflux-core/src/lib.rs). The crate is not published to crates.io yet; for now, clone this repository and use a local path dependency:

```toml
[dependencies]
convoflux-core = { path = "../convoflux/crates/convoflux-core" }
```

Generate the API reference locally with `cargo doc -p convoflux-core --open`.

For end-to-end live integrations, pass real audio from an application worker thread and consume
`TranscriptionEvent`s continuously. The crate guide covers model selection, audio formats,
timestamps, streaming, backpressure, and orderly shutdown. The binary’s `--save jsonl,vtt,srt`
outputs are a file-based handoff for agents that watch session directories.

## Report a problem

Include the exact command, macOS version, launch app, input and output device names, and whether you used headphones. Say whether you reached `[READY]`, whether both channels worked, and whether Ctrl+C reached `[DONE]`. If startup stalls, include the last `[TRACE]` line. If transcription is missing, say whether you can hear the speech in the corresponding WAV. A log excerpt with transcript text removed is enough to start.
