use std::collections::BTreeMap;

use capsid_core::len_u64;
use capsid_database::{Result, StoreError};
use capsid_model::{
    LedgerId, Name, RequestId,
    ledger::{Ledger, Shard, State},
    project::Limit,
    time::UnixMillis,
};

use crate::{
    controller::{
        ControllerStore,
        ledgers::{
            Receipt, get, insert, remove, replayed,
            shards::{insert_shard, new_shard, shards_of},
            update, update_shard,
        },
        projects::quota,
    },
    named,
    receipts::{self, RequestKind},
};

impl ControllerStore {
    // The ledger that an earlier attempt of the fork made: the same request's,
    // or an unfinished copy of the same source, which then goes on.
    pub fn find_ledger_fork(
        &self,
        request: RequestId,
        source: LedgerId,
        name: &Name,
        at: Option<u64>,
    ) -> Result<Option<Ledger>> {
        let replayed = replayed(
            &self.connection,
            self.scope,
            request,
            |receipt| match receipt {
                Receipt::Fork {
                    source: old_source,
                    name: old_name,
                    at: old_at,
                    ledger,
                } if (old_source, &old_name, old_at) == (source, name, at) => Some(ledger),
                _ => None,
            },
        )?;
        if let Some(ledger) = replayed {
            if ledger.state == State::Removed {
                return Err(StoreError::conflict(format!(
                    "the copy to ledger {name} failed, or the ledger was removed since"
                )));
            }
            return Ok(Some(ledger));
        }

        let source: Ledger = named::find_named(&self.connection, self.scope, source)?;
        let Some(ledger) = named::get_in::<Ledger>(&self.connection, source.project, name)?
            .filter(|ledger| ledger.source == Some(source.id))
        else {
            return Ok(None);
        };
        let Some(index) = at else {
            return Ok(Some(ledger));
        };
        let same = shards_of(&self.connection, ledger.id)?
            .iter()
            .all(|shard| shard.copied_through == Some(index));
        Ok(same.then_some(ledger))
    }

    // A new ledger named `name` with the limits of `source` and its shards that take
    // entries, which the API fills with what each held through its index in
    // `through`. It
    // refuses every call but the copy's until `finish_fork`.
    pub fn fork_ledger(
        &mut self,
        request: RequestId,
        source: LedgerId,
        name: &Name,
        at: Option<u64>,
        through: &BTreeMap<u32, u64>,
        now: UnixMillis,
    ) -> Result<Ledger> {
        if let Some(ledger) = self.find_ledger_fork(request, source, name, at)? {
            return Ok(ledger);
        }

        let tx = self.connection.write()?;
        let source: Ledger = named::find_named(&tx, self.scope, source)?;
        let shards: Vec<Shard> = shards_of(&tx, source.id)?
            .into_iter()
            .filter(Shard::is_current)
            .collect();
        if let Some(shard) = shards.iter().find(|shard| shard.needs_parent()) {
            return Err(StoreError::busy(format!(
                "shard {} has no snapshot yet, so a copy of it would lack what its parent has",
                shard.label()
            )));
        }

        if !shards
            .iter()
            .map(|shard| shard.number)
            .eq(through.keys().copied())
        {
            return Err(StoreError::busy(format!(
                "the shards of ledger {} changed; ask again",
                source.name
            )));
        }

        named::ensure_free::<Ledger>(&tx, source.project, name.as_str())?;
        quota::admit_record(&tx, self.home, source.project, Limit::Ledgers)?;
        quota::admit_records(
            &tx,
            self.home,
            source.project,
            Limit::LedgerShards,
            len_u64(shards.len()),
        )?;
        let ledger = Ledger {
            id: LedgerId::new(),
            name: name.clone(),
            forgotten: 0,
            source: Some(source.id),
            ..source.clone()
        };
        insert(&tx, &ledger, now)?;
        for (shard, copied_through) in shards.iter().zip(through.values()) {
            let mut copy = new_shard(&ledger, shard.number);
            copy.note.clone_from(&shard.note);
            copy.copied_through = Some(*copied_through);
            insert_shard(&tx, &mut copy)?;
        }

        let receipt = Receipt::Fork {
            source: source.id,
            name: name.clone(),
            at,
            ledger: ledger.id,
        };
        receipts::insert(&tx, self.scope, RequestKind::Ledger, request, &receipt, now)?;
        tx.commit()?;
        Ok(ledger)
    }

    // Ends a fork's copy, so the ledger takes every call.
    pub fn finish_fork(&mut self, ledger: LedgerId, now: UnixMillis) -> Result<Ledger> {
        let tx = self.connection.write()?;
        let mut ledger: Ledger = named::find_named(&tx, self.scope, ledger)?;
        if ledger.source.take().is_some() {
            for mut shard in shards_of(&tx, ledger.id)? {
                shard.copied_through = None;
                update_shard(&tx, &mut shard, now)?;
            }

            update(&tx, &ledger, now)?;
            tx.commit()?;
        }
        Ok(ledger)
    }

    // Removes a fork whose copy can't be finished.
    pub fn cancel_fork(&mut self, ledger: LedgerId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        if let Some(mut ledger) = get(&tx, ledger)?.filter(|ledger| ledger.source.is_some()) {
            remove(&tx, &mut ledger, now)?;
        }
        tx.commit()
    }
}
