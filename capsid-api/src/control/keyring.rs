use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::secret::{self, SealingKey, Share};
use capsid_model::keyring::{Added, SealKind, SealRequest, Status};
use capsid_store::NewSeal;

fn status(context: &Context<'_>) -> Result<Status> {
    let mut status = context.store.keyring_status()?;
    status.sealed = context.keyring.is_sealed();
    status.shares_held = u8::try_from(context.keyring.shares_held()).unwrap_or(u8::MAX);
    Ok(status)
}

// Seals the root key for `request`: with a new root when the cluster has no
// keyring yet, otherwise with the unsealed one.
fn seal(context: &mut Context<'_>, request: SealRequest, create: bool) -> Result<Added> {
    let file = context.keyring.seal_file();
    let (kind, seal) = match request {
        SealRequest::File => (
            SealKind::File,
            NewSeal::File(file.as_ref().ok_or_else(|| {
                Error::invalid(
                    "this controller has no seal file; start its daemon with --seal-file",
                )
            })?),
        ),
        SealRequest::Shamir { shares, threshold } => {
            (SealKind::Shamir, NewSeal::Shamir { shares, threshold })
        }
    };
    let shares = if create {
        let root = SealingKey::random()?;
        let shares = context.store.create_keyring(&root, &seal, context.wall)?;
        context.keyring.unseal(root);
        shares
    } else {
        context
            .store
            .add_seal(&context.keyring.root()?, &seal, context.wall)?
    };
    Ok(Added {
        kind,
        shares: shares
            .iter()
            .map(|share| share.encode().to_string())
            .collect(),
    })
}

pub(crate) struct Inspect;

impl Request for Inspect {
    type Reply = Status;

    fn run(self, context: Context<'_>) -> Result<Status> {
        status(&context)
    }
}

pub(crate) struct Initialize {
    pub seal: SealRequest,
}

impl Request for Initialize {
    type Reply = Added;

    fn run(self, mut context: Context<'_>) -> Result<Added> {
        seal(&mut context, self.seal, true)
    }
}

pub(crate) struct AddSeal {
    pub seal: SealRequest,
}

impl Request for AddSeal {
    type Reply = Added;

    fn run(self, mut context: Context<'_>) -> Result<Added> {
        seal(&mut context, self.seal, false)
    }
}

pub(crate) struct RemoveSeal {
    pub kind: SealKind,
}

impl Request for RemoveSeal {
    type Reply = Status;

    fn run(self, context: Context<'_>) -> Result<Status> {
        context.store.remove_seal(self.kind)?;
        status(&context)
    }
}

// Holds a Shamir share; once a threshold of them arrived, rebuilds the root
// key and unseals this controller with it.
pub(crate) struct Unseal {
    pub share: String,
}

impl Request for Unseal {
    type Reply = Status;

    fn run(self, context: Context<'_>) -> Result<Status> {
        if !context.keyring.is_sealed() {
            return status(&context);
        }

        let share = Share::parse(&self.share)?;
        let threshold = context
            .store
            .shamir_threshold()?
            .ok_or_else(|| Error::conflict("the keyring has no Shamir seal"))?;
        let held = context.keyring.add_share(share);
        if held.len() >= usize::from(threshold) {
            let root = SealingKey::from_bytes(&secret::combine(&held)?)?;
            if context.store.verify_root(&root).is_err() {
                context.keyring.clear_shares();
                return Err(Error::denied(
                    "the shares do not open the keyring; enter them again",
                ));
            }

            context.keyring.unseal(root);
        }
        status(&context)
    }
}

// Starts a keyring term that new project keys are sealed under; the leader
// moves the older keys to it in the background.
pub(crate) struct Rotate;

impl Request for Rotate {
    type Reply = Status;

    fn run(self, context: Context<'_>) -> Result<Status> {
        context
            .store
            .rotate_keyring(&context.keyring.root()?, context.wall)?;
        status(&context)
    }
}
