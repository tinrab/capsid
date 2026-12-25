use std::str::FromStr;

use capsid_host::{Error, Result};

// Where the X11 keysyms of Unicode characters begin.
const UNICODE: u32 = 0x0100_0000;

const RETURN: u32 = 0xff0d;

const TAB: u32 = 0xff09;

const NAMED: [(&str, u32); 25] = [
    ("alt", 0xffe9),
    ("backspace", 0xff08),
    ("capslock", 0xffe5),
    ("control", 0xffe3),
    ("ctrl", 0xffe3),
    ("delete", 0xffff),
    ("down", 0xff54),
    ("end", 0xff57),
    ("enter", RETURN),
    ("escape", 0xff1b),
    ("home", 0xff50),
    ("insert", 0xff63),
    ("left", 0xff51),
    ("menu", 0xff67),
    ("meta", 0xffeb),
    ("pagedown", 0xff56),
    ("pageup", 0xff55),
    ("plus", 0x2b),
    ("return", RETURN),
    ("right", 0xff53),
    ("shift", 0xffe1),
    ("space", 0x20),
    ("super", 0xffeb),
    ("tab", TAB),
    ("up", 0xff52),
];

// F1; the others follow it.
const FUNCTION: u32 = 0xffbe;

const FUNCTION_KEYS: u32 = 12;

pub(crate) fn of_character(character: char) -> u32 {
    match character {
        '\n' | '\r' => RETURN,
        '\t' => TAB,
        // These are their own keysyms.
        ' '..='~' | '\u{a0}'..='\u{ff}' => character.into(),
        other => UNICODE | u32::from(other),
    }
}

// Keys that are held together, in the order they are pressed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Chord(pub Vec<u32>);

impl FromStr for Chord {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        value.split('+').map(key).collect::<Result<_>>().map(Self)
    }
}

fn key(name: &str) -> Result<u32> {
    let mut characters = name.chars();
    if let (Some(character), None) = (characters.next(), characters.next()) {
        return Ok(of_character(character));
    }

    let lower = name.to_ascii_lowercase();
    // `ArrowLeft` and `Page_Up` are names of the same keys elsewhere.
    let plain = lower.replace('_', "");
    let plain = plain.strip_prefix("arrow").unwrap_or(&plain);
    if let Some((_, key)) = NAMED.iter().find(|(known, _)| *known == plain) {
        return Ok(*key);
    }

    plain
        .strip_prefix('f')
        .and_then(|number| number.parse().ok())
        .filter(|number| (1..=FUNCTION_KEYS).contains(number))
        .map(|number: u32| FUNCTION + number - 1)
        .ok_or_else(|| {
            Error::invalid(format!(
                "there is no key {name:?}; a key is a character, or a name such as enter, escape, \
                 or f5, and ctrl+shift+t presses three"
            ))
        })
}
