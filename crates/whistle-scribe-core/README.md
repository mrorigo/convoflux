# whistle-scribe-core

Capture-independent local audio transcription using Cactus Whistle. Feed complete interleaved
`f32` utterances or stream 16 kHz mono chunks, then consume typed partial and final transcript
events. This crate does not select audio devices, install signal handlers, write recordings, or
print output.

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
Only one session can own the Whistle engine in a process. Submission and event queues are bounded;
drain events during long sessions, and submit audio from worker threads rather than real-time
device callbacks. One utterance is limited to 30 seconds; split longer media into segments.

The zero-filled samples above demonstrate the buffer shape only. Replace them with real audio;
silence normally produces no useful transcript.
