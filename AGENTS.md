# AGENTS.md — Development Guide for Antigravity

Convoflux implements macOS audio capture and local conversation transcription in Rust. It supports the Cactus Whistle backend and the Phonon-2.5 backend through the capture-independent `convoflux-core` crate.

## 1. Non-Negotiable Architectural Invariants

Agents modifying this codebase MUST preserve these four runtime invariants:

1. **Hard Real-Time Core Audio Callback (`src/tap.rs`):**
   - `tap_io_proc` executes on `coreaudiod`'s real-time HAL thread (~10.67 ms deadline @ 48 kHz / 512 frames).
   - **NEVER** allocate (`Vec`, `String`, `Box`), acquire locks (`Mutex`, `RwLock`), perform file/network I/O, or log inside `tap_io_proc` or `cpal`'s input callback.
   - Communicate exclusively via lock-free SPSC ring buffers (`rtrb::Producer<f32>`).
2. **Core Audio Teardown Ordering (`SystemAudioTap::drop`):**
   - Always tear down in exact reverse creation order:
     `AudioDeviceStop` -> `AudioDeviceDestroyIOProcID` -> `AudioHardwareDestroyAggregateDevice` -> `AudioHardwareDestroyProcessTap` -> drop callback state box.
   - Reversing this sequence causes HAL zombie aggregate devices or `EXC_BAD_ACCESS` on exit.
3. **Single Selected Transcription Engine Per Process (`crates/convoflux-core/src/session.rs`):**
   - All transcription requests from `[LOCAL]` and `[REMOTE]` pipelines MUST serialize through one `TranscriptionSession` worker, which owns the selected Whistle or Phonon-2.5 engine.
   - When Whistle is selected, `cactus-rs` permits only one loaded `Whistle` model per OS process; a second `Whistle::builder(...).build()` returns `Error::EngineBusy`.
   - At most one `cactus_rs::whistle::Stream` is open at a time. If simultaneous crosstalk occurs on the secondary channel while a stream is active, `StreamFinish` automatically falls back to `whistle.transcribe(&full_pcm)` so zero audio is dropped.
4. **macOS TCC Info.plist Section:**
   - `.cargo/config.toml` embeds `Info.plist` into `__TEXT,__info_plist`. Do not remove `NSAudioCaptureUsageDescription` or `NSMicrophoneUsageDescription`; without them, `AudioHardwareCreateProcessTap` succeeds silently (`OSStatus 0`) while delivering all-zero float buffers.

## 2. Module Map

| File | Responsibility |
| :--- | :--- |
| `src/main.rs` | CLI parsing (`clap`), session output handling, `Ctrl+C` signal handling, and orchestration through `CaptureManager`. |
| `src/mcp.rs` | Stdio MCP server, tool schemas, capture-control thread, and bounded cursor-addressable transcript event history. MCP protocol output uses stdout; logs use stderr. |
| `src/capture_manager.rs` | Reusable microphone/system-audio start/stop lifecycle, device selection, capture worker ownership, and ordered transcription-event draining. |
| `src/tap.rs` | `objc2-core-audio` FFI wrapper for `CATapDescription` + private `AudioAggregateDevice` (`SystemAudioTap`). |
| `src/capture.rs` | SPSC consumer thread used by the capture library: downmix, `rubato` resampling (native rate -> 16 kHz), optional WAV archiving, RMS + hangover VAD, and submission through the public session client. |
| `src/lib.rs` | Public macOS capture library exports, including `CaptureManager`, `CaptureConfig`, and `CaptureInfo`. |
| `crates/convoflux-core/src/lib.rs` | Public capture-independent API, audio types, model configuration, transcript records, and events. |
| `crates/convoflux-core/src/session.rs` | Single process-wide Whistle worker, batch normalization, streaming utterance handles, and event delivery. |

## 3. Build & Verification Commands

```bash
# Type-check & verify FFI bindings on Apple Silicon macOS
cargo check --workspace

# Build optimized release binary (embeds Info.plist)
cargo build --workspace --release

# Verify offline/mic-only capture without active outbound audio
cargo run --release -- --no-remote-tap --show-partials
```

## 4. Planned Next Engineering Tasks (Antigravity Backlog)

When continuing development in Antigravity, prioritize these modular extensions:

1. **Per-Application PID Process Tap (`src/tap.rs`):**
   - Add `--app-pid <PID>` / `--app-name <NAME>` CLI flags.
   - Translate target PIDs to Core Audio process objects via `kAudioHardwarePropertyTranslatePIDToProcessObject` and initialize `CATapDescription` with `initStereoMixdownOfProcesses:` instead of `initStereoGlobalTapButExcludeProcesses:`.
2. **Bluetooth Device Hot-Swap Listener (`src/tap.rs` & `src/capture.rs`):**
   - Register `AudioObjectAddPropertyListener` on `kAudioHardwarePropertyDefaultOutputDevice` and `kAudioHardwarePropertyDefaultInputDevice`.
   - When AirPods connect or disconnect mid-call, gracefully rebuild `SystemAudioTap` and reinitialize `rubato::SincFixedIn` if the nominal sample rate changes (e.g., 48 kHz A2DP <-> 16 kHz HFP).
3. **Keyword Biasing (`crates/convoflux-core/src/session.rs`):**
   - Add keyword biasing through `cactus_rs::whistle::TranscribeOptions` to improve domain-specific term recognition. Language pinning is already available through `--lang` for `en`, `de`, `fr`, `es`, `it`, `nl`, and `pl`.
4. **Silero / Neural VAD Upgrade (`src/capture.rs`):**
   - Replace fixed RMS threshold (`vad_rms_threshold`) with an adaptive noise-floor estimator or lightweight neural VAD so low-volume Bluetooth HFP mic frames do not clip word onsets.
5. **Local Action Routing with `cactus_rs::needle::Needle` (`crates/convoflux-core/src/session.rs`):**
   - `Needle` and `Whistle` share the same in-process Cactus engine lock. Optionally pipe `[LOCAL]` voice commands (e.g., *"bookmark that"*, *"create action item"*) into `Needle` tool calls while preserving full call transcription.
