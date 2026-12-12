use std::path::PathBuf;
use whistle_scribe_core::{
    AudioBuffer, AudioFormat, Error, Language, ModelSource, SessionConfig, TranscriptionEvent,
};

#[test]
fn constructs_a_local_model_session_configuration_without_loading_the_model() {
    let config = SessionConfig::builder()
        .model_source(ModelSource::Local(PathBuf::from("model.cact")))
        .language(Language::English)
        .build();

    assert!(config.is_ok());
}

#[test]
fn accepts_interleaved_audio_and_rejects_incomplete_frames() {
    let format = AudioFormat::new(48_000, 2).expect("valid audio format");
    assert!(AudioBuffer::new(format, &[0.1, 0.2, 0.3, 0.4]).is_ok());
    assert!(matches!(
        AudioBuffer::new(format, &[0.1, 0.2, 0.3]),
        Err(Error::InvalidAudio(_))
    ));
}

#[test]
fn parses_only_languages_supported_by_whistle() {
    assert_eq!("en".parse::<Language>().unwrap(), Language::English);
    assert!("sv".parse::<Language>().is_err());
    let _event_type_is_public = std::mem::size_of::<Option<TranscriptionEvent>>();
}
