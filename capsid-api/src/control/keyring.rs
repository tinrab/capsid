use capsid_controller::{Context, Request};
use capsid_error::{Error, Result};
use capsid_host::secret::{self, SealingKey, Share};
use capsid_model::keyring::{Added, SealKind, SealRequest, Status};
use capsid_store::NewSeal;

fn status(context: &Context<'_>) -> Result<Status> {
    Ok(context.store.keyring_status(context.keyring)?)
}

// The seal `request` names, with `file` this controller's seal file.
fn new_seal(request: SealRequest, file: Option<&SealingKey>) -> Result<NewSeal<'_>> {
    Ok(match request {
        SealRequest::File => NewSeal::File(file.ok_or_else(|| {
            Error::invalid("this controller has no seal file; start its daemon with --seal-file")
        })?),
        SealRequest::Shamir { shares, threshold } => NewSeal::Shamir { shares, threshold },
    })
}

fn added(seal: &NewSeal<'_>, shares: &[Share]) -> Added {
    Added {
        kind: seal.kind(),
        shares: shares
            .iter()
            .map(|share| share.encode().to_string())
            .collect(),
    }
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

    fn run(self, context: Context<'_>) -> Result<Added> {
        let file = context.keyring.seal_file();
        let seal = new_seal(self.seal, file.as_ref())?;
        let root = SealingKey::random()?;
        let shares = context.store.create_keyring(&root, &seal, context.wall)?;
        context.keyring.unseal(root);
        Ok(added(&seal, &shares))
    }
}

pub(crate) struct AddSeal {
    pub seal: SealRequest,
}

impl Request for AddSeal {
    type Reply = Added;

    fn run(self, context: Context<'_>) -> Result<Added> {
        let file = context.keyring.seal_file();
        let seal = new_seal(self.seal, file.as_ref())?;
        let shares = context
            .store
            .add_seal(&context.keyring.root()?, &seal, context.wall)?;
        Ok(added(&seal, &shares))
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

        let share: Share = self.share.parse()?;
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
