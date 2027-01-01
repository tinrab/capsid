use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    CallId, FunctionId, Instance,
    function::{
        Call, CallState, Receipt, Recorded, SendRequest, Slept, StepKind, StepName, Stored, Waiting,
    },
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore,
    functions::calls::{self, Readable, files, find_any, update_call},
    projects::terms_for,
};

const STEP_BY_NAME: &str = "
    SELECT record FROM function_call_steps WHERE call = ?1 AND kind = ?2 AND name = ?3";

const PUT_STEP: &str = "
    INSERT INTO function_call_steps (call, kind, name, files, record) VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT (call, kind, name) DO UPDATE SET files = excluded.files, record = excluded.record";

const COUNT_STEPS: &str = "SELECT COUNT(*) FROM function_call_steps WHERE call = ?1";

const MESSAGE_BY_NAME: &str =
    "SELECT record FROM function_call_messages WHERE call = ?1 AND name = ?2";

const INSERT_MESSAGE: &str =
    "INSERT INTO function_call_messages (call, name, files, record) VALUES (?1, ?2, ?3, ?4)";

const DELETE_MESSAGE: &str = "DELETE FROM function_call_messages WHERE call = ?1 AND name = ?2";

const COUNT_MESSAGES: &str = "SELECT COUNT(*) FROM function_call_messages WHERE call = ?1";

const DELETE_STEPS: &str = "DELETE FROM function_call_steps WHERE call = ?1";

const DELETE_MESSAGES: &str = "DELETE FROM function_call_messages WHERE call = ?1";

pub(crate) const LIST_FILES: &str = "
    SELECT files FROM function_call_steps WHERE files IS NOT NULL
    UNION
    SELECT files FROM function_call_messages WHERE files IS NOT NULL";

// What the call recorded goes with its record.
pub(crate) fn forget(connection: &Connection, call: CallId) -> Result<()> {
    records::execute(connection, DELETE_STEPS, [call])?;
    records::execute(connection, DELETE_MESSAGES, [call])?;
    Ok(())
}

fn find(
    connection: &Connection,
    call: CallId,
    kind: StepKind,
    name: &StepName,
) -> Result<Option<Recorded>> {
    records::get(connection, STEP_BY_NAME, params![call, kind, name])
}

// A message sent to the call that no wait has received yet.
fn message(connection: &Connection, call: CallId, name: &StepName) -> Result<Option<Stored>> {
    records::get(connection, MESSAGE_BY_NAME, params![call, name])
}

fn put(
    connection: &Connection,
    call: CallId,
    kind: StepKind,
    name: &StepName,
    recorded: &Recorded,
) -> Result<()> {
    let files = match recorded {
        Recorded::Value { value } => files(value),
        Recorded::Sleep { .. } | Recorded::Receiving { .. } | Recorded::TimedOut => None,
    };
    records::execute(
        connection,
        PUT_STEP,
        params![call, kind, name, files, records::encode(recorded)?],
    )?;
    Ok(())
}

// Refuses one more step past the call's ceiling.
fn admit_step(connection: &Connection, call: &Call) -> Result<()> {
    let steps = records::count(connection, COUNT_STEPS, [call.id])?;
    terms_for(connection, call.project, None)?.check_function_steps(steps + 1)?;
    Ok(())
}

// The call that the instance runs: only its current attempt records steps.
fn running(connection: &Connection, instance: &Instance, call: CallId) -> Result<Call> {
    let found = find_any(connection, call)?;
    if found.place.map(|place| place.attempt) != Some(instance.attempt)
        || !matches!(found.state, CallState::Running { .. })
    {
        return Err(StoreError::conflict(
            "the call isn't running in this sandbox",
        ));
    }
    Ok(found)
}

// A call that waits leaves its sandbox, which a caller reading a stream
// would see as a break.
fn may_wait(call: &Call) -> Result<()> {
    if call.stream {
        return Err(StoreError::conflict(
            "a call sent as a stream can't sleep or wait for a message",
        ));
    }
    Ok(())
}

impl ControllerStore {
    pub fn call_step(
        &self,
        instance: &Instance,
        call: CallId,
        name: &StepName,
    ) -> Result<Option<Stored>> {
        running(&self.connection, instance, call)?;
        Ok(match find(&self.connection, call, StepKind::Step, name)? {
            Some(Recorded::Value { value }) => Some(value),
            _ => None,
        })
    }

    // The first result recorded for a name counts, so an attempt that sends
    // it again changes nothing.
    pub fn record_step(
        &mut self,
        instance: &Instance,
        call: CallId,
        name: &StepName,
        value: Stored,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let found = running(&tx, instance, call)?;
        if find(&tx, call, StepKind::Step, name)?.is_some() {
            return Ok(());
        }

        admit_step(&tx, &found)?;
        put(&tx, call, StepKind::Step, name, &Recorded::Value { value })?;
        tx.commit()
    }

    // Starts the sleep the first time, and says whether it is over. One that
    // isn't is what the call waits for once it reports `suspended`.
    pub fn sleep_step(
        &mut self,
        instance: &Instance,
        call: CallId,
        name: &StepName,
        ms: u64,
        now: UnixMillis,
    ) -> Result<Slept> {
        let tx = self.connection.write()?;
        let mut found = running(&tx, instance, call)?;
        let until = match find(&tx, call, StepKind::Sleep, name)? {
            Some(Recorded::Sleep { until }) => until,
            Some(_) => return Err(StoreError::corrupt("a sleep has another kind of record")),
            None => {
                terms_for(&tx, found.project, None)?.check_function_sleep(ms)?;
                admit_step(&tx, &found)?;
                let until = now.after(ms);
                put(&tx, call, StepKind::Sleep, name, &Recorded::Sleep { until })?;
                until
            }
        };
        let done = until.reached_by(now);
        if !done {
            may_wait(&found)?;
            found.waiting = Some(Waiting::Sleep {
                name: name.clone(),
                until,
            });
            save_running(&tx, &found)?;
        }

        tx.commit()?;
        Ok(Slept { until, done })
    }

    // Takes the message `name` if it came, or gives up once the wait that
    // the first try started is over.
    pub fn receive_step(
        &mut self,
        instance: &Instance,
        call: CallId,
        name: &StepName,
        timeout_ms: u64,
        now: UnixMillis,
    ) -> Result<Receipt<Stored>> {
        let tx = self.connection.write()?;
        let mut found = running(&tx, instance, call)?;
        let until = match find(&tx, call, StepKind::Message, name)? {
            Some(Recorded::Value { value }) => return Ok(Receipt::Message { value }),
            Some(Recorded::TimedOut) => return Ok(Receipt::TimedOut),
            Some(Recorded::Receiving { until }) => until,
            Some(Recorded::Sleep { .. }) => {
                return Err(StoreError::corrupt("a wait has another kind of record"));
            }
            None => {
                terms_for(&tx, found.project, None)?.check_function_sleep(timeout_ms)?;
                admit_step(&tx, &found)?;
                now.after(timeout_ms)
            }
        };
        let receipt = if let Some(value) = message(&tx, call, name)? {
            put(
                &tx,
                call,
                StepKind::Message,
                name,
                &Recorded::Value {
                    value: value.clone(),
                },
            )?;
            records::execute(&tx, DELETE_MESSAGE, params![call, name])?;
            Receipt::Message { value }
        } else if until.reached_by(now) {
            put(&tx, call, StepKind::Message, name, &Recorded::TimedOut)?;
            Receipt::TimedOut
        } else {
            may_wait(&found)?;
            put(
                &tx,
                call,
                StepKind::Message,
                name,
                &Recorded::Receiving { until },
            )?;
            found.waiting = Some(Waiting::Message {
                name: name.clone(),
                until,
            });
            save_running(&tx, &found)?;
            Receipt::Waiting { until }
        };
        tx.commit()?;
        Ok(receipt)
    }

    // Keeps a message for a wait of its name, and wakes the call if it waits
    // for it.
    pub fn send_message(
        &mut self,
        function: FunctionId,
        request: &SendRequest<Stored>,
        readable: &Readable,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut call = find_any(&tx, request.call)?;
        if call.function != function || !readable.includes(&call) {
            return Err(StoreError::missing(
                Resource::Call,
                request.call.to_string(),
            ));
        }

        if !call.state.unfinished() {
            return Err(StoreError::conflict("the call has ended"));
        }

        // The same message sent again, as after a lost answer, changes nothing.
        let name = &request.name;
        let held = match find(&tx, call.id, StepKind::Message, name)? {
            Some(Recorded::Value { value }) => Some(Some(value)),
            Some(Recorded::TimedOut) => Some(None),
            _ => message(&tx, call.id, name)?.map(Some),
        };
        match held {
            Some(Some(value)) if value == request.value => return Ok(()),
            Some(_) => {
                return Err(StoreError::conflict(format!(
                    "the call already has a message named {name}"
                )));
            }
            None => {}
        }

        let held = records::count(&tx, COUNT_MESSAGES, [call.id])?;
        terms_for(&tx, call.project, None)?.check_function_steps(held + 1)?;
        records::execute(
            &tx,
            INSERT_MESSAGE,
            params![
                call.id,
                name,
                files(&request.value),
                records::encode(&request.value)?
            ],
        )?;
        if let (CallState::Queued { .. }, Some(Waiting::Message { name: awaited, .. })) =
            (&call.state, &call.waiting)
            && awaited == name
        {
            call.state = CallState::Queued {
                not_before: Some(now),
            };
            update_call(&tx, &call, 0)?;
        }
        tx.commit()
    }
}

// When a suspended call is due: once its sleep ends, or its wait does, or at
// once when the message it waits for is there.
pub(crate) fn wakes_at(
    connection: &Connection,
    call: &Call,
    now: UnixMillis,
) -> Result<UnixMillis> {
    Ok(match &call.waiting {
        Some(Waiting::Sleep { until, .. }) => *until,
        Some(Waiting::Message { name, until }) => {
            if message(connection, call.id, name)?.is_some() {
                now
            } else {
                *until
            }
        }
        None => {
            return Err(StoreError::conflict(
                "the call neither sleeps nor waits for a message",
            ));
        }
    })
}

fn save_running(connection: &Connection, call: &Call) -> Result<()> {
    let timeout_ms = calls::timeout_ms(connection, call)?;
    update_call(connection, call, timeout_ms)
}
