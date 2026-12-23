use std::num::TryFromIntError;

use capsid_core::units::{SECOND_MS, SECOND_NANOS};
use capsid_guest::{Error, Result};
use rustix::time::{self, ClockId, Timespec};

// Steps the guest's wall clock by `offset_ms`, for a fault that tests how the
// programs take a jump in time.
pub(crate) fn step(offset_ms: i64) -> Result<()> {
    let second = i128::from(SECOND_NANOS);
    let now = time::clock_gettime(ClockId::Realtime);
    let nanos = i128::from(now.tv_sec) * second
        + i128::from(now.tv_nsec)
        + i128::from(offset_ms) * (second / i128::from(SECOND_MS));
    let out_of_range = |error: TryFromIntError| {
        Error::invalid("the stepped clock is out of range").with_source(error)
    };
    let stepped = Timespec {
        tv_sec: i64::try_from(nanos.div_euclid(second)).map_err(out_of_range)?,
        tv_nsec: i64::try_from(nanos.rem_euclid(second)).map_err(out_of_range)?,
    };
    time::clock_settime(ClockId::Realtime, stepped)?;
    Ok(())
}
