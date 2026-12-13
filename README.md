# bt-whistle-scribe beta

## Keep your agent in the loop on calls

Capture your microphone and Mac playback as separate channels, then transcribe both locally with Whistle. `LOCAL` is your microphone; `REMOTE` is system playback. The resulting timestamped transcripts and subtitles can feed an agent workflow, meeting notes, or video tools.

The binary does not connect to an agent or send it audio. It saves files locally, which your agent or automation can consume. Rust developers can use the library API to build a tighter integration and receive transcript events directly.

Transcription runs on your Mac. The first run downloads model weights and needs internet access. Audio recordings and transcripts stay local unless you choose to share or process them elsewhere.

## Install the beta

Use an Apple Silicon Mac running macOS 14.2 or later. Rust and Cargo are not required to run a release binary. Download the latest release from [GitHub Releases](https://github.com/mrorigo/whistle-scribe/releases/latest), or use Terminal:

```sh
curl -L -o bt-whistle-scribe-macos-arm64.tar.gz \
  https://github.com/mrorigo/whistle-scribe/releases/latest/download/bt-whistle-scribe-macos-arm64.tar.gz
tar -xzf bt-whistle-scribe-macos-arm64.tar.gz
cd bt-whistle-scribe-macos-arm64
```

Run the beta from **Terminal.app**. When prompted, allow microphone access. For system playback capture, also allow **Screen & System Audio Recording**. If a prompt was dismissed, check **System Settings → Privacy & Security → Microphone** and **Screen & System Audio Recording**, then relaunch.

The beta binary is not signed or notarized yet, so macOS may show a security warning. Only run a binary you downloaded from the project’s GitHub Releases page and trust.

## Run the smoke tests

**1. Microphone only**

```sh
./bt-whistle-scribe --no-remote-tap --lang en
```

Wait for `[READY]`. Speak a few English sentences, pause between them, and look for `[LOCAL]` text. After each pause, check that the final summary includes word times. Press Ctrl+C and wait for `[DONE]`.

**2. Microphone and system playback**

```sh
./bt-whistle-scribe --lang en
```

Once you see `[READY]`, speak a sentence, pause, then play a separate spoken clip on the Mac. Use headphones if available so the mic doesn't also pick up the clip. Check for your speech under `[LOCAL]` and playback under `[REMOTE]`. Try overlapping them once and check that both utterances appear in the final transcript. Stop with Ctrl+C and confirm the output files open.

## Useful options

| Option | What it does |
| --- | --- |
| `--lang en` | Pins English. Omit for automatic detection. Whistle accepts one language per run: `en`, `de`, `fr`, `es`, `it`, `nl`, or `pl`. Swedish is unsupported. |
| `--mic-name MacBook` | Selects the first microphone whose name contains `MacBook`. |
| `--show-partials` | Shows tentative streaming text alongside settled `[COMMIT]` text. |
| `--out-dir PATH` | Changes the output root from `recordings/`. |
| `--save wav,jsonl,vtt,srt` | Selects files to save. This is the default and preserves all outputs. Use a subset such as `--save jsonl,vtt`, or `--save none` to save no files. |
| `--weights PATH` | Uses an existing local `whistle.cact` file. |

## Check the recording

The console prints the session directory, usually `recordings/session_YYYYMMDD_HHMMSS/`.

- `local_mic.wav` contains microphone audio when WAV output is enabled.
- `remote_tap.wav` contains system playback and is created when the tap is enabled.
- `transcript.jsonl` contains one JSON record per finalized utterance, with the source, language, text, and word times relative to the utterance and the session.
- `<track>.vtt` and `<track>.srt` contain phrase-level subtitle cues for each track (for example `local.vtt` and `remote.srt`). Cue times use the session media timeline. Separate files preserve overlapping local and remote speech; JSONL retains word-level times.

The WAVs, when enabled, are 16 kHz, 16-bit mono. Use test speech you have permission to record. Recordings and transcripts may contain private content. Review them before sharing.

## Build an agent integration

There are two Rust APIs, depending on who owns audio capture:

- [`bt-whistle-scribe`](#capture-mac-audio-and-transcribe) captures the Mac microphone and optional system playback, then emits typed transcript events. This capture API is currently macOS-only and is not published to crates.io.
- [`whistle-scribe-core`](crates/whistle-scribe-core/README.md) accepts caller-provided audio and emits the same event types. Use it when your application already owns audio capture, for example from a video or meeting pipeline.

### Capture Mac audio and transcribe

Add the repository as a path dependency:

```toml
[dependencies]
bt-whistle-scribe = { path = "../whistle-scribe" }
whistle-scribe-core = { path = "../whistle-scribe/crates/whistle-scribe-core" }
```

Then start a manager, drain its event queue continuously, and stop it from your application's control flow:

```rust,no_run
use std::{path::PathBuf, time::Duration};
use bt_whistle_scribe::{CaptureConfig, CaptureManager};
use whistle_scribe_core::{ModelSource, SessionConfig, TranscriptionEvent};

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

Use [`whistle-scribe-core`](crates/whistle-scribe-core/README.md), the capture-independent library. It accepts caller-provided audio, serializes work through one Whistle engine, and emits typed partial and final transcript events with track IDs and media timestamps. It does not open audio devices or write files, so your application can connect its own meeting, video, or agent pipeline.

Start with the [crate API guide](crates/whistle-scribe-core/README.md) and public types in [`crates/whistle-scribe-core/src/lib.rs`](crates/whistle-scribe-core/src/lib.rs). The crate is not published to crates.io yet; for now, clone this repository and use a local path dependency:

```toml
[dependencies]
whistle-scribe-core = { path = "../whistle-scribe/crates/whistle-scribe-core" }
```

Generate the API reference locally with `cargo doc -p whistle-scribe-core --open`.

For end-to-end live integrations, pass audio from an application worker thread and consume `TranscriptionEvent`s continuously. The binary’s `--save jsonl,vtt,srt` outputs are a simple file-based handoff for agents that watch session directories.

```rust,no_run
use std::path::PathBuf;
use std::time::Duration;
use whistle_scribe_core::{
    AudioBuffer, AudioFormat, ModelSource, SessionConfig, TranscriptionEvent,
    TranscriptionSession,
};

let config = SessionConfig::builder()
    .model_source(ModelSource::Local(PathBuf::from("whistle.cact")))
    .build()?;
let mut session = TranscriptionSession::start(config)?;

// Audio samples are interleaved f32; media timestamps are seconds on the caller's timeline.
let samples = vec![0.0_f32; 48_000];
let format = AudioFormat::new(48_000, 1)?;
let audio = AudioBuffer::new(format, &samples)?;
session
    .client()
    .transcribe("meeting/mix", 12.0, 13.0, audio)?;

while let Some(event) = session.recv_event_timeout(Duration::from_millis(100))? {
    if let TranscriptionEvent::Final(record) = event {
        println!("{}", record.text);
        break;
    }
}
session.shutdown()?;
# Ok::<(), whistle_scribe_core::Error>(())
```

Choose `ModelSource::DownloadIfMissing` explicitly when automatic cache download is acceptable.
One session owns Whistle's process-wide engine; clone its client for submitting multiple tracks.
The client uses bounded input and event queues and may block under backpressure. Drain events
during long sessions and submit from a worker thread, not an audio device callback. The library's
rustdoc has the complete API reference.

## Report a problem

Include the exact command, macOS version, launch app, input and output device names, and whether you used headphones. Say whether you reached `[READY]`, whether both channels worked, and whether Ctrl+C reached `[DONE]`. If startup stalls, include the last `[TRACE]` line. If transcription is missing, say whether you can hear the speech in the corresponding WAV. A log excerpt with transcript text removed is enough to start.
