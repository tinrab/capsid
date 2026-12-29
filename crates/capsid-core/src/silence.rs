use std::time::Duration;

use crate::units::{HOUR_MS, MINUTE_MS};

// The longest that a limit may let a connection through Capsid be silent.
pub const MAX_SILENCE_MS: u64 = HOUR_MS;

// Every relay on the way closes a connection that is silent for this long,
// so that a dead one goes. It is longer than any limit, which ends the
// connection first, where someone can be told why.
pub const RELAY_IDLE_TIMEOUT: Duration = Duration::from_millis(MAX_SILENCE_MS + MINUTE_MS);
