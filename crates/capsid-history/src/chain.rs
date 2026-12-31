// Operations whose order is known: layers of them, where everything in one
// comes before everything in the next.

use crate::event::Event;

// Two operations of which the first has to come before the second, but began
// after the second had ended.
pub(crate) fn contradiction<'a, 'h>(
    layers: &[Vec<&'a Event<'h>>],
) -> Option<(&'a Event<'h>, &'a Event<'h>)> {
    let mut latest: Option<&Event<'h>> = None;
    for layer in layers {
        if let Some(before) = latest
            && let Some(after) = layer.iter().find(|event| event.end < before.start)
        {
            return Some((before, after));
        }

        latest = latest
            .into_iter()
            .chain(layer.iter().copied())
            .max_by_key(|event| event.start);
    }
    None
}
