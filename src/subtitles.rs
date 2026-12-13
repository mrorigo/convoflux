use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use whistle_scribe_core::TranscriptRecord;

#[derive(Default)]
pub struct SubtitleExporter {
    tracks: BTreeMap<String, TrackWriters>,
    save_vtt: bool,
    save_srt: bool,
}

struct TrackWriters {
    next_cue: u64,
    vtt: Option<BufWriter<File>>,
    srt: Option<BufWriter<File>>,
}

impl SubtitleExporter {
    pub fn new(save_vtt: bool, save_srt: bool) -> Self {
        Self {
            tracks: BTreeMap::new(),
            save_vtt,
            save_srt,
        }
    }

    pub fn write_record(&mut self, directory: &Path, record: &TranscriptRecord) -> Result<()> {
        if (!self.save_vtt && !self.save_srt) || record.text.trim().is_empty() {
            return Ok(());
        }
        if !record.media_start_seconds.is_finite()
            || !record.media_end_seconds.is_finite()
            || record.media_start_seconds < 0.0
            || record.media_end_seconds <= record.media_start_seconds
        {
            bail!(
                "invalid subtitle interval for track '{}': {}..{}",
                record.track_id,
                record.media_start_seconds,
                record.media_end_seconds
            );
        }

        let key = safe_track_name(&record.track_id);
        let writers = if let Some(writers) = self.tracks.get_mut(&key) {
            writers
        } else {
            let writers = TrackWriters::create(directory, &key, self.save_vtt, self.save_srt)?;
            self.tracks.entry(key.clone()).or_insert(writers)
        };
        let start = format_timestamp(record.media_start_seconds)?;
        let end = format_timestamp(record.media_end_seconds)?;
        let text = record.text.split_whitespace().collect::<Vec<_>>().join(" ");
        let cue = writers.next_cue;
        if let Some(vtt) = writers.vtt.as_mut() {
            writeln!(vtt, "\n{cue}\n{start} --> {end}\n{}", escape_vtt(&text))?;
        }
        if let Some(srt) = writers.srt.as_mut() {
            writeln!(
                srt,
                "{cue}\n{start_srt} --> {end_srt}\n{text}\n",
                start_srt = start.replace('.', ","),
                end_srt = end.replace('.', ",")
            )?;
        }
        writers.next_cue = writers
            .next_cue
            .checked_add(1)
            .context("subtitle cue counter overflow")?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        for writers in self.tracks.values_mut() {
            if let Some(vtt) = writers.vtt.as_mut() {
                vtt.flush()?;
            }
            if let Some(srt) = writers.srt.as_mut() {
                srt.flush()?;
            }
        }
        Ok(())
    }
}

impl TrackWriters {
    fn create(directory: &Path, track: &str, save_vtt: bool, save_srt: bool) -> Result<Self> {
        let vtt = if save_vtt {
            let vtt_path = directory.join(format!("{track}.vtt"));
            let mut writer = BufWriter::new(create_output(&vtt_path)?);
            writeln!(writer, "WEBVTT")?;
            Some(writer)
        } else {
            None
        };
        let srt = if save_srt {
            let srt_path = directory.join(format!("{track}.srt"));
            Some(BufWriter::new(create_output(&srt_path)?))
        } else {
            None
        };
        Ok(Self {
            next_cue: 1,
            vtt,
            srt,
        })
    }
}

fn create_output(path: &PathBuf) -> Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)
        .with_context(|| format!("could not create subtitle file {}", path.display()))
}

fn safe_track_name(track: &str) -> String {
    let name = track
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect::<String>();
    if name.is_empty() || name.chars().all(|ch| ch == '_') {
        "track".into()
    } else {
        name
    }
}

fn format_timestamp(seconds: f64) -> Result<String> {
    if !seconds.is_finite() || seconds < 0.0 || seconds > (u64::MAX / 3_600) as f64 {
        bail!("subtitle timestamp is outside the supported range");
    }
    let millis = (seconds * 1_000.0).round() as u64;
    let hours = millis / 3_600_000;
    let minutes = (millis / 60_000) % 60;
    let secs = (millis / 1_000) % 60;
    let millis = millis % 1_000;
    Ok(format!("{hours:02}:{minutes:02}:{secs:02}.{millis:03}"))
}

fn escape_vtt(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(test)]
mod tests {
    use super::{escape_vtt, format_timestamp, safe_track_name};

    #[test]
    fn timestamps_round_milliseconds_and_carry() {
        assert_eq!(format_timestamp(3_599.999_6).unwrap(), "01:00:00.000");
        assert_eq!(format_timestamp(61.25).unwrap(), "00:01:01.250");
    }

    #[test]
    fn track_names_are_safe_and_stable() {
        assert_eq!(safe_track_name("REMOTE"), "remote");
        assert_eq!(safe_track_name("meeting/mix"), "meeting_mix");
        assert_eq!(safe_track_name("../"), "track");
    }

    #[test]
    fn vtt_text_escapes_markup_delimiters() {
        assert_eq!(escape_vtt("A & <B>"), "A &amp; &lt;B&gt;");
    }
}
