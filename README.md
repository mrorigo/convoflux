# bt-whistle-scribe beta

Record your microphone and Mac playback as separate channels and transcribe both on your Mac with Whistle. The console labels your microphone `LOCAL` and system playback `REMOTE`. Transcription runs locally. The first build and first launch may need internet access to download the engine and model weights.

## Set up

Use an Apple Silicon Mac running macOS 14.2 or later, with Rust and Cargo installed. Run the beta from **Terminal.app**. A launch attributed to VS Code has stalled during microphone setup on the development Mac.

From a clean checkout, build once from the repository root. This embeds the microphone and system audio permission descriptions in the app binary.

```sh
cargo rustc --release --locked -- -C "link-arg=-Wl,-sectcreate,__TEXT,__info_plist,$PWD/Info.plist"
```

When prompted, allow microphone access. For the playback test, also allow system audio recording. If a prompt was dismissed, check **System Settings → Privacy & Security → Microphone** and **Screen & System Audio Recording**, then relaunch.

## Run the smoke tests

**1. Microphone only**

```sh
./target/release/bt-whistle-scribe --no-remote-tap --lang en
```

Wait for `[READY]`. Speak a few English sentences, pause between them, and look for `[LOCAL]` text. After each pause, check that the final summary includes word times. Press Ctrl+C and wait for `[DONE]`.

**2. Microphone and system playback**

```sh
./target/release/bt-whistle-scribe --lang en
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

## Use the transcription library

The workspace also contains `whistle-scribe-core`. It accepts caller-provided audio and emits
typed events; it does not open devices, install signal handlers, write files, or print to the
terminal. Complete utterances may use interleaved `f32` audio from 8–192 kHz and 1–8 channels.
Live utterances can use `UtteranceStream::push_pcm_16khz_mono` for incremental commits. Each
utterance is limited to 30 seconds; split longer media at known boundaries.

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
