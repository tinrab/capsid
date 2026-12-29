use std::{fs::File, path::PathBuf};

use capsid_core::units::mib;
use capsid_error::{Error, Result};
use capsid_host::{ImageWorkDir, StateRoot};
use capsid_image::Blobs;
use capsid_model::{
    AttemptId, ProcessIdentity,
    image::{Image, Layer},
};
use capsid_protocol::{
    ContentDigest,
    image::{FailureCategory, ImageFailure},
};
use rustix::process::Resource;
use serde::{Deserialize, Serialize};

// A layer is read as a stream, so the largest image takes no more.
const MEMORY_MIB: u64 = 1024;

const MAX_OPEN_FILES: u64 = 128;

// What the helper of a check reads.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Request {
    // The helper unpacks the archive of an OCI layout first.
    Archive {
        path: PathBuf,

        reference: Option<String>,
    },

    // The image's blobs are in the layout, except for layers in `known`.
    Blobs {
        image: ContentDigest,

        known: Vec<Layer>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Outcome {
    Checked { image: Box<Image> },
    Failed { failure: ImageFailure },
}

// The helper process that reads the bytes of an image, which are a stranger's.
pub fn run_check(root: &StateRoot, id: AttemptId, owner: &ProcessIdentity) -> Result<()> {
    if !capsid_host::bind_to_owner(owner)? {
        return Err(Error::internal(
            "the daemon that asked for the check is gone",
        ));
    }

    capsid_host::limit_resources(&[
        (Resource::As, mib(MEMORY_MIB)),
        (Resource::Nofile, MAX_OPEN_FILES),
    ])?;
    let work = root.image_work_of(id);
    let request: Request = capsid_host::read_json(&work.request())?;
    let outcome = match check(&work, request) {
        Ok(image) => Outcome::Checked {
            image: Box::new(image),
        },
        Err(error) => Outcome::Failed {
            failure: error.image_failure(FailureCategory::ConversionFailed),
        },
    };
    Ok(capsid_host::atomic_json(&work.result(), &outcome)?)
}

fn check(work: &ImageWorkDir, request: Request) -> Result<Image> {
    let layout = work.layout();
    let (image, known) = match request {
        Request::Archive { path, reference } => {
            capsid_image::unpack_transport(File::open(path)?, &layout)?;
            let image = capsid_image::select_from_layout(&layout, reference.as_deref())?;
            (image, Vec::new())
        }
        Request::Blobs { image, known } => (image, known),
    };
    Ok(capsid_image::check(
        &Blobs::of_layout(&layout),
        &image,
        &known,
    )?)
}
