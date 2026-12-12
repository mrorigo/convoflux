# bt-whistle-scribe

Dual-channel macOS Bluetooth/System audio capture and real-time attributed speech-to-text built in Rust with `cactus-rs` (**Whistle**).

## Architecture Overview

1. **Outbound Headphone/Bluetooth Tap (`[REMOTE]`):** Uses macOS 14.2+ Core Audio Process Tap (`AudioHardwareCreateProcessTap` + private `AudioAggregateDevice`) to intercept 48 kHz float32 stereo PCM before AAC/SBC encoding without muting playback or forcing Bluetooth HFP profile degradation.
2. **Microphone Input (`[LOCAL]`):** Captures your Bluetooth headset mic (when already in a call) or MacBook built-in mic (`--mic-name MacBook` to preserve A2DP stereo playback during solo dictation).
3. **Two-Stage Streaming + Word Alignment (`WhistleActor`):**
   - **Incremental Streaming Commits:** Pushes ~240 ms 16 kHz mono chunks into `whistle.stream()` (`stream.push()` / `stream.finish()`), emitting low-latency `[COMMIT]` text deltas as Whistle settles on words.
   - **Word-Level Timestamps:** Upon utterance pause/completion, aligns exact per-word offsets via `whistle.transcribe()` (`transcript.words()`) anchored to the monotonic session clock, persisting structured records to `transcript.jsonl` alongside lossless 16 kHz mono `local_mic.wav` and `remote_tap.wav`.

## Prerequisites

- **Apple Silicon Mac (`aarch64-apple-darwin`)** running **macOS 14.2+** (`cactus-rs` links Cactus Compute's prebuilt Apple Silicon engine; Intel macOS is unsupported upstream).
- **Rust toolchain** (`cargo`).
- **Permissions:** `.cargo/config.toml` embeds `Info.plist` directly into `__TEXT,__info_plist` so macOS prompts for **Microphone** and **Screen & System Audio Recording** permissions.

## Usage

```bash
# Build and run (auto-downloads & caches SHA-256 verified whistle.cact on first run)
cargo run --release -- --show-partials

# Solo dictation while listening to music on Bluetooth headphones (keeps A2DP stereo active):
cargo run --release -- --mic-name "MacBook"

# Use local whistle.cact weights offline:
cargo run --release -- --weights ./whistle.cact
```

## Output Artifacts

Each session creates `recordings/session_YYYYMMDD_HHMMSS/`:
- `local_mic.wav` — 16 kHz, 16-bit mono PCM archive of `[LOCAL]` audio.
- `remote_tap.wav` — 16 kHz, 16-bit mono PCM archive of `[REMOTE]` audio.
- `transcript.jsonl` — Append-only JSON Lines ledger with `source`, `language`, `session_start_sec`, `session_end_sec`, `text`, and `words[]` (`word`, `rel_start_sec`, `rel_end_sec`, `session_start_sec`, `session_end_sec`).
