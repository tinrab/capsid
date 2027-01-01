use capsid_core::random::Rng;
use capsid_history::{
    Answer, Call, History, Item, Kind, Model, Operation, Outcome, Page, Verdict, check,
};

const HISTORIES: u64 = 60_000;

const KEYS: [&str; 2] = ["a", "b"];

#[derive(Clone, Copy, PartialEq)]
enum Shape {
    Register,
    Deletes,
    List,
    Set,
}

// What a key holds: a register at most one value.
type State = Vec<String>;

#[test]
fn test_check_agrees_with_every_order_tried() {
    for shape in [Shape::Register, Shape::Deletes, Shape::List, Shape::Set] {
        let model = match shape {
            Shape::Set => Model::Set,
            _ => Model::Kv,
        };
        let mut explained = 0;
        for seed in 0..HISTORIES {
            let history = random(&mut Rng::new(seed), shape);
            let expected = KEYS.iter().all(|key| {
                let operations: Vec<_> = history.operations.iter().collect();
                ordered(&operations, key, &State::new(), shape)
            });
            let report = check(&history, model);
            assert_eq!(
                report.verdict != Verdict::Violation,
                expected,
                "seed {seed}: {report}{:#?}",
                history.operations
            );
            assert!(report.undecided.is_empty(), "seed {seed}");
            explained += u64::from(expected);
        }

        assert!(
            (HISTORIES / 10..HISTORIES * 9 / 10).contains(&explained),
            "{explained} of the histories have an order"
        );
    }
}

fn random(rng: &mut Rng, shape: Shape) -> History {
    let mut history = History::default();
    let mut written: Vec<String> = Vec::new();
    for index in 0..2 + rng.below(6) {
        let start = rng.below(20);
        let key = KEYS[usize::from(rng.chance(20))].to_owned();
        let value = format!("v{index}");
        let seen =
            |rng: &mut Rng, written: &[String]| written.get(rng.index(written.len() + 1)).cloned();
        let elements = |rng: &mut Rng, written: &[String]| {
            let mut elements: Vec<_> = written.iter().filter(|_| rng.chance(70)).cloned().collect();
            if rng.chance(20) {
                elements.reverse();
            }
            elements
        };
        let choice = rng.below(10);
        let (call, answer) = match shape {
            Shape::List | Shape::Set if choice < 5 => {
                let elements = elements(rng, &written);
                let answer = if elements.is_empty() && rng.chance(50) {
                    Answer::Value(None)
                } else {
                    Answer::Elements(elements)
                };
                (Call::Read { key }, Some(answer))
            }
            Shape::List | Shape::Set => (
                Call::Add {
                    key,
                    element: value,
                },
                None,
            ),
            Shape::Deletes if choice < 2 => (Call::Delete { key }, None),
            _ if choice < 4 => (Call::Write { key, value }, None),
            _ if choice < 6 => {
                let from = seen(rng, &written);
                let deletes = shape == Shape::Deletes && rng.chance(30);
                (
                    Call::Swap {
                        key,
                        from,
                        to: (!deletes).then_some(value),
                    },
                    None,
                )
            }
            _ if choice < 7 => {
                let items = KEYS
                    .iter()
                    .filter_map(|key| {
                        Some(Item {
                            key: (*key).to_owned(),
                            value: seen(rng, &written)?,
                        })
                    })
                    .collect();
                (
                    Call::Range {
                        from: String::new(),
                        to: "c".to_owned(),
                        limit: 2,
                    },
                    Some(Answer::Page(Page { items, next: None })),
                )
            }
            _ => (Call::Read { key }, Some(Answer::Value(seen(rng, &written)))),
        };
        if let Call::Write { value, .. }
        | Call::Swap {
            to: Some(value), ..
        }
        | Call::Add { element: value, .. } = &call
        {
            written.push(value.clone());
        }

        let current = matches!(call, Call::Swap { .. })
            .then(|| seen(rng, &written))
            .flatten();
        let (outcome, end) = match rng.below(10) {
            0..2 => (Outcome::Unknown, None),
            2 => (Outcome::Refused { current }, Some(start + rng.below(8))),
            _ => (Outcome::Ok { answer }, Some(start + rng.below(8))),
        };
        history.operations.push(Operation {
            process: index,
            node: None,
            call,
            outcome,
            start,
            end,
            line: 0,
        });
    }
    history
}

// Whether the operations left can follow each other from `state` on.
fn ordered(left: &[&Operation], key: &str, state: &State, shape: Shape) -> bool {
    if left.iter().all(|operation| operation.end.is_none()) {
        return true;
    }

    (0..left.len()).any(|index| {
        let next = left[index];
        let mut rest = left.to_vec();
        rest.remove(index);
        let too_early = rest
            .iter()
            .any(|other| other.end.is_some_and(|end| end < next.start));
        !too_early
            && apply(next, key, state, shape)
                .is_some_and(|state| ordered(&rest, key, &state, shape))
    })
}

fn apply(operation: &Operation, key: &str, state: &State, shape: Shape) -> Option<State> {
    let same = || Some(state.clone());
    if operation.call.key().is_some_and(|other| other != key) {
        return same();
    }

    let holds = |value: Option<&String>| state.first() == value;
    match (&operation.call, &operation.outcome) {
        (_, Outcome::Refused { current: None })
        | (Call::Read { .. } | Call::Range { .. }, Outcome::Unknown) => same(),
        (_, Outcome::Refused { current }) => holds(current.as_ref()).then(|| state.clone()),
        (Call::Read { .. } | Call::Range { .. }, Outcome::Ok { answer }) => {
            let agrees = match answer.as_ref()? {
                Answer::Value(value) => holds(value.as_ref()),
                Answer::Page(page) => holds(
                    page.items
                        .iter()
                        .find(|item| item.key == key)
                        .map(|item| &item.value),
                ),
                Answer::Elements(elements) if shape == Shape::Set => {
                    let mut elements = elements.clone();
                    elements.sort();
                    let mut state = state.clone();
                    state.sort();
                    elements == state
                }
                Answer::Elements(elements) => elements == state,
            };
            agrees.then(|| state.clone())
        }
        (Call::Write { value, .. }, _) => Some(vec![value.clone()]),
        (Call::Swap { from, to, .. }, _) => {
            holds(from.as_ref()).then(|| to.iter().cloned().collect())
        }
        (Call::Delete { .. }, _) => Some(State::new()),
        (Call::Add { element, .. }, _) => Some(state.iter().chain([element]).cloned().collect()),
    }
}

#[test]
fn test_stale_read_names_what_contradicts_it() -> capsid_history::Result<()> {
    let lines = r#"
{"time": 10, "type": "invoke", "process": 0, "f": "write", "key": "k", "value": "1"}
{"time": 20, "type": "ok", "process": 0, "f": "write"}
{"time": 30, "type": "info", "process": "nemesis", "f": "start", "value": {"step": 1, "kind": "partition", "target": "kv-1", "hit": "holder"}}
{"time": 40, "type": "invoke", "process": 0, "f": "cas", "key": "k", "value": ["1", "2"], "node": "kv-0"}
{"time": 41, "type": "invoke", "process": 1, "f": "write", "key": "k", "value": "3"}
{"time": 50, "type": "ok", "process": 0, "f": "cas"}
{"time": 60, "type": "info", "process": 1, "f": "write", "error": "it timed out"}
{"time": 70, "type": "invoke", "process": 2, "f": "read", "key": "k", "node": "kv-1"}
{"time": 80, "type": "ok", "process": 2, "f": "read", "value": "1"}
"#;
    let report = check(&History::read(lines.as_bytes())?, Model::Kv);
    let [violation] = report.violations.as_slice() else {
        panic!("{report}");
    };
    assert_eq!(violation.kind, Kind::StaleRead);
    let processes: Vec<_> = violation
        .operations
        .iter()
        .map(|operation| operation.process)
        .collect();
    assert_eq!(processes, [0, 2]);
    assert_eq!(violation.steps.len(), 1);
    Ok(())
}
