use std::io::Write;

use capsid_error::Result;
use capsid_model::{
    CallId,
    function::{MARK_BYTES, marked},
};

// Prints what one call wrote to the log of its sandbox: the lines with its mark,
// and those without one, which any call may have written.
pub(crate) struct CallOutput {
    call: CallId,

    // The start of a line whose call isn't known yet.
    open: Vec<u8>,

    // Whether the rest of the line is shown.
    shown: Option<bool>,
}

impl CallOutput {
    pub(crate) fn new(call: CallId) -> Self {
        Self {
            call,
            open: Vec::new(),
            shown: None,
        }
    }

    pub(crate) fn write(&mut self, bytes: &[u8], out: &mut impl Write) -> Result<()> {
        for part in bytes.split_inclusive(|byte| *byte == b'\n') {
            let ends = part.ends_with(b"\n");
            match self.shown {
                Some(true) => out.write_all(part)?,
                Some(false) => {}
                None => {
                    self.open.extend_from_slice(part);
                    if !ends && self.open.starts_with(b"[") && self.open.len() < MARK_BYTES {
                        continue;
                    }

                    let (shown, line) = match marked(&self.open) {
                        Some((call, line)) => (call == self.call, line),
                        None => (true, self.open.as_slice()),
                    };
                    if shown {
                        out.write_all(line)?;
                    }

                    self.shown = Some(shown);
                    self.open.clear();
                }
            }

            if ends {
                self.shown = None;
            }
        }
        Ok(())
    }

    // Prints the start of a line that nothing follows.
    pub(crate) fn finish(&mut self, out: &mut impl Write) -> Result<()> {
        out.write_all(&self.open)?;
        self.open.clear();
        self.shown = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result as Tested;

    use super::*;

    #[test]
    fn test_a_call_gets_its_own_lines_and_those_of_no_call() -> Tested {
        let (call, other) = (CallId::new(), CallId::new());
        let log = format!("load\n[{call}] one\n[{other}] two\n[x] three\n[{call}] \n[fo");
        for size in [1, 7, log.len()] {
            let mut output = CallOutput::new(call);
            let mut printed = Vec::new();
            for bytes in log.as_bytes().chunks(size) {
                output.write(bytes, &mut printed)?;
            }

            output.finish(&mut printed)?;
            assert_eq!(str::from_utf8(&printed)?, "load\none\n[x] three\n\n[fo");
        }
        Ok(())
    }
}
