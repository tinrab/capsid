use std::time::Duration;

const _: () = assert!(usize::BITS <= u64::BITS);

// A length or count as the `u64` that records and wire fields hold; every
// supported target has a `usize` no wider than 64 bits.
pub fn len_u64(value: usize) -> u64 {
    value as u64
}

// Milliseconds for a record or wire field, saturating at `u64::MAX`, which
// is hundreds of millions of years.
pub fn millis(duration: Duration) -> u64 {
    // no-slop-allow: no-saturating-try-from -- saturating is the meaning; `u64::MAX` milliseconds is hundreds of millions of years
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

// Declares crate-local checked integer conversions that report the crate
// error's `out_of_range(name)`, as `to_i64(value, "what")`.
#[macro_export]
macro_rules! checked_conversions {
    ($error:ty { $($name:ident -> $ty:ty),* $(,)? }) => {
        $(
            pub(crate) fn $name(
                value: impl ::core::convert::TryInto<$ty>,
                name: &str,
            ) -> ::core::result::Result<$ty, $error> {
                // A failed conversion says only that the value was out of range.
                value.try_into().map_err(|_| <$error>::out_of_range(name))
            }
        )*
    };
}
