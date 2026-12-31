// The ledgers that a worker follows, since its sandboxes bind them or it keeps
// some of their entries: the shards of each, as the leader last told it. Each
// ledger is also in a file, so that after a restart sandboxes reach their
// ledgers without a leader.

use std::{collections::BTreeMap, fs, future::Future, path::PathBuf, sync::Arc, time::Duration};

use capsid_core::{Category, IgnoreNotFound as _, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::{Entries, StateRoot};
use capsid_model::{
    LedgerId, NodeId, ShardId,
    ledger::{FollowedLedger, FollowedShard, ShardList, ShardPage, ShardState},
};
use tokio::{sync::watch, time};

// How long a call waits for a ledger or a shard that the leader may be about to
// name, such as one of a sandbox that just came here.
const KNOWN_TIMEOUT: Duration = Duration::from_secs(5);

// How long the request that creates shards waits until this worker knows them.
const CREATED_TIMEOUT: Duration = Duration::from_secs(15);

const MAX_FILE_BYTES: u64 = 64 * MIB;

type Held = BTreeMap<LedgerId, Arc<FollowedLedger>>;

struct Inner {
    root: StateRoot,

    held: watch::Sender<Held>,
}

#[derive(Clone)]
pub struct FollowedLedgers(Arc<Inner>);

// The shards of one ledger at one time.
pub(crate) struct Known {
    ledger: LedgerId,

    followed: Arc<FollowedLedger>,
}

fn sequencer_of(ledger: LedgerId, shard: &FollowedShard) -> Result<(ShardId, NodeId)> {
    let sequencer = shard.sequencer.ok_or_else(|| {
        Error::busy(format!(
            "shard {} of ledger {ledger} has no sequencer yet",
            shard.listed.shard
        ))
    })?;
    Ok((shard.id, sequencer))
}

impl Known {
    fn find(&self, number: u32) -> Result<&FollowedShard> {
        let Self { ledger, followed } = self;
        if number >= followed.next_shard {
            return Err(Error::busy(format!(
                "this worker knows no shard {number} of ledger {ledger} yet"
            )));
        }

        let shard = followed
            .shards
            .get(&number)
            .filter(|shard| shard.listed.state != ShardState::Removed)
            .ok_or_else(|| {
                Error::not_found(format!("shard {number} of ledger {ledger} was removed"))
            })?;
        if shard.listed.state == ShardState::Lost {
            return Err(Error::conflict(format!(
                "shard {number} of ledger {ledger} is lost: every worker that kept its entries is gone"
            )));
        }
        Ok(shard)
    }

    pub(crate) fn sequencer(&self, number: u32) -> Result<(ShardId, NodeId)> {
        sequencer_of(self.ledger, self.find(number)?)
    }
}

// Brings `followed` up to the leader's newest version.
async fn fetch_all<F>(
    ledger: LedgerId,
    followed: &mut FollowedLedger,
    fetch: impl Fn(LedgerId, u64) -> F,
) -> Result<()>
where
    F: Future<Output = Result<ShardPage>>,
{
    let mut after = Some(followed.version());
    while let Some(version) = after {
        after = followed.take(version, fetch(ledger, version).await?);
    }
    Ok(())
}

impl FollowedLedgers {
    pub fn open(root: StateRoot) -> Result<Self> {
        let directory = root.followed_ledgers();
        fs::create_dir_all(&directory)?;
        capsid_host::sweep_temporaries(&directory)?;
        let mut held = Held::new();
        for (ledger, path) in capsid_host::named_entries::<LedgerId>(&directory, Entries::Skip)? {
            let followed: FollowedLedger = capsid_host::read_json_within(&path, MAX_FILE_BYTES)?;
            held.insert(ledger, Arc::new(followed));
        }
        Ok(Self(Arc::new(Inner {
            root,
            held: watch::Sender::new(held),
        })))
    }

    fn file(&self, ledger: LedgerId) -> PathBuf {
        self.0.root.followed_ledgers().join(ledger.to_string())
    }

    pub fn versions(&self) -> BTreeMap<LedgerId, u64> {
        self.0
            .held
            .borrow()
            .iter()
            .map(|(ledger, followed)| (*ledger, followed.version()))
            .collect()
    }

    pub fn get(&self, ledger: LedgerId) -> Option<Arc<FollowedLedger>> {
        self.0.held.borrow().get(&ledger).cloned()
    }

    // Follows the ledgers of `newest`, and no others, each up to its newest
    // version. `fetch` asks the leader for the page after a version.
    pub async fn follow<F>(
        &self,
        newest: &BTreeMap<LedgerId, u64>,
        fetch: impl Fn(LedgerId, u64) -> F,
    ) -> Result<()>
    where
        F: Future<Output = Result<ShardPage>>,
    {
        for ledger in self.versions().into_keys() {
            if !newest.contains_key(&ledger) {
                self.0.held.send_modify(|held| {
                    held.remove(&ledger);
                });
                fs::remove_file(self.file(ledger)).ignore_not_found()?;
            }
        }

        for (ledger, version) in newest {
            let known = self.get(*ledger);
            let mut followed = known.as_deref().cloned().unwrap_or_default();
            if known.is_some() && followed.version() == *version {
                continue;
            }

            match fetch_all(*ledger, &mut followed, &fetch).await {
                // It was removed since, or its last sandbox here ended, as the
                // leader's next answer says.
                Err(error)
                    if matches!(
                        error.category(),
                        Category::NotFound | Category::PermissionDenied
                    ) =>
                {
                    continue;
                }
                fetched => fetched?,
            }

            capsid_host::atomic_json(&self.file(*ledger), &followed)?;
            self.0.held.send_modify(|held| {
                held.insert(*ledger, Arc::new(followed));
            });
        }
        Ok(())
    }

    // Waits until `ready` says so of a ledger, for at most `limit`, and answers
    // with what is known of it then.
    async fn wait(
        &self,
        ledger: LedgerId,
        limit: Duration,
        ready: impl Fn(&FollowedLedger) -> bool,
    ) -> Option<Arc<FollowedLedger>> {
        let mut held = self.0.held.subscribe();
        let news = held.wait_for(|held| held.get(&ledger).is_some_and(|known| ready(known)));
        let _ = time::timeout(limit, news).await;
        self.get(ledger)
    }

    pub(crate) async fn known(&self, ledger: LedgerId) -> Result<Known> {
        self.wait(ledger, KNOWN_TIMEOUT, |_| true)
            .await
            .map(|followed| Known { ledger, followed })
            .ok_or_else(|| {
                Error::busy(format!(
                    "this worker does not know the shards of ledger {ledger} yet"
                ))
            })
    }

    pub(crate) async fn find(&self, ledger: LedgerId, number: u32) -> Result<FollowedShard> {
        let mut known = self.known(ledger).await?;
        if number >= known.followed.next_shard
            && let Some(followed) = self
                .wait(ledger, KNOWN_TIMEOUT, |known| number < known.next_shard)
                .await
        {
            known.followed = followed;
        }
        known.find(number).cloned()
    }

    // The shard that a call names, and the worker that answers for it.
    pub(crate) async fn sequencer(
        &self,
        ledger: LedgerId,
        number: u32,
    ) -> Result<(ShardId, NodeId)> {
        sequencer_of(ledger, &self.find(ledger, number).await?)
    }

    // What changed in a ledger's list of shards after version `after`, as soon as
    // something did, or nothing after `limit`.
    pub async fn list(&self, ledger: LedgerId, after: u64, limit: Duration) -> Result<ShardList> {
        let known = self.known(ledger).await?;
        let newest = self
            .wait(ledger, limit, |known| known.version() > after)
            .await;
        Ok(newest.unwrap_or(known.followed).since(after))
    }

    // Waits until this worker knows a ledger up to `version`, which one of its
    // sandboxes just made.
    pub async fn reach(&self, ledger: LedgerId, version: u64) -> Result<()> {
        let reached = self
            .wait(ledger, CREATED_TIMEOUT, |known| known.version() >= version)
            .await;
        if reached.is_none_or(|known| known.version() < version) {
            return Err(Error::timed_out(format!(
                "this worker did not hear of the new shards of ledger {ledger} in time"
            )));
        }
        Ok(())
    }
}
