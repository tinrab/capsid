use std::collections::HashMap;

use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_model::{ProjectId, project::queue_refusal};

// Admits one more queued item of `project` unless the queue named `queue`, or
// the project's share of it, is full.
pub(crate) fn admit<T>(
    queue: &str,
    capacity: u64,
    project: ProjectId,
    queued: &[T],
    owner: impl Fn(&T) -> ProjectId,
) -> Result<()> {
    let held = queued.iter().filter(|item| owner(item) == project).count();
    match queue_refusal(
        queue,
        capacity,
        project,
        len_u64(held),
        len_u64(queued.len()),
    ) {
        Some(refusal) => Err(Error::busy(refusal)),
        None => Ok(()),
    }
}

// Orders queued work so that projects take turns: each project's first item,
// then each one's second, and so on, in queue order within a turn. One
// project's long queue then does not hold back another project's first item.
pub(crate) fn in_turns<T>(items: Vec<T>, project: impl Fn(&T) -> ProjectId) -> Vec<T> {
    let mut turns: HashMap<ProjectId, usize> = HashMap::new();
    let mut ranked: Vec<(usize, T)> = items
        .into_iter()
        .map(|item| {
            let turn = turns.entry(project(&item)).or_default();
            *turn += 1;
            (*turn, item)
        })
        .collect();
    ranked.sort_by_key(|(turn, _)| *turn);
    ranked.into_iter().map(|(_, item)| item).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_projects_take_turns_in_queue_order() {
        let (team, other) = (ProjectId::new(), ProjectId::new());
        let queue = vec![(team, 0), (team, 1), (team, 2), (other, 3), (other, 4)];
        let order: Vec<_> = in_turns(queue, |(project, _)| *project)
            .into_iter()
            .map(|(_, index)| index)
            .collect();
        assert_eq!(order, [0, 3, 1, 4, 2]);
    }
}
