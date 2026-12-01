pub const FAMILY: &str = "gatelog";

pub const VERSION: u8 = 1;

const RELEASES: [(u8, Option<&str>); 1] = [(VERSION, None)];

#[must_use]
pub fn releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(VERSION),
        "the newest gate log format is registered last"
    );
    formats
}
