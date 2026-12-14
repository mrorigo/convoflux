# whistle-scribe-core

Capture-independent local audio transcription. Feed complete interleaved `f32` utterances or
stream 16 kHz mono chunks, then consume typed transcript events. Whistle is the default backend
and supports interim updates. Phonon-2.5 runs utterance-at-a-time and emits a final event after
`finish`. Enable the `phonon-25` feature and use
`ModelSource::Phonon25DownloadIfMissing` or `ModelSource::Phonon25Local` to select Phonon-2.5;
its Rust API runs complete utterances and emits final events without language metadata. This
crate does not select audio devices, install signal handlers, write recordings, or print output.

## Basic use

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

`ModelSource::DownloadIfMissing` explicitly opts into Cactus cache lookup and network download.
Phonon-2.5 uses the published `phonon-rs` runtime. Its model archive is pinned to a Hugging Face
revision and verified against Fermion Research's SHA-256 manifest. The model weights are under
CC BY 4.0; see the [Phonon-2.5 model card](https://huggingface.co/FermionResearch/Phonon-2.5).
Only one selected model session can run in a process. Submission and event queues are bounded;
drain events during long sessions, and submit audio from worker threads rather than real-time
device callbacks. One utterance is limited to 30 seconds; split longer media into segments.

The zero-filled samples above demonstrate the buffer shape only. Replace them with real audio;
silence normally produces no useful transcript.
