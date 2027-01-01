use std::path::PathBuf;

use capsid_artifact::{ImageBlobs, Listing, Versions};
use capsid_dataset as dataset;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::image::Image;
use capsid_offsite::Space;
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
use capsid_volume::backup as volume_backup;

// A file that the records name, and where this controller has it.
pub(crate) struct Named {
    pub(crate) space: Space,

    pub(crate) digest: ContentDigest,

    pub(crate) path: PathBuf,

    pub(crate) owner: String,
}

// Every file that a restored cluster needs and that the controllers have.
pub(crate) fn named(root: &StateRoot, store: &ControllerStore) -> Result<Vec<Named>> {
    let mut named = Vec::new();
    let blobs = ImageBlobs::of(root);
    let images = store.list_image_records()?;
    for blob in images.iter().flat_map(Image::blobs) {
        named.push(Named {
            space: Space::Cluster,
            path: blobs.pieces().path(&blob.digest),
            owner: format!("blob {} of an image", blob.digest),
            digest: blob.digest,
        });
    }

    for bundle in store.referenced_bundles()? {
        named.push(Named {
            space: Space::Cluster,
            path: root.bundle(&bundle),
            owner: format!("bundle {bundle}"),
            digest: bundle,
        });
    }

    for version in store.list_dataset_versions()? {
        named.extend(of_version(
            Space::Project(version.project),
            &dataset::versions(root, version.project),
            &version.manifest,
            &format!("dataset version {}", version.manifest),
        )?);
    }

    for backup in store.list_backups(None)? {
        let Some(content) = &backup.content else {
            continue;
        };
        named.extend(of_version(
            Space::Project(backup.project),
            &volume_backup::stored(root, backup.project),
            &content.manifest,
            &format!("backup {} of volume {}", backup.id, backup.volume_name),
        )?);
    }

    named.sort_by(|one, other| (one.space, &one.digest).cmp(&(other.space, &other.digest)));
    named.dedup_by(|one, other| (one.space, &one.digest) == (other.space, &other.digest));
    Ok(named)
}

// A version whose manifest isn't here is one file that is missing.
fn of_version<L: Listing>(
    space: Space,
    versions: &Versions<L>,
    manifest: &ContentDigest,
    owner: &str,
) -> Result<Vec<Named>> {
    let files = if versions.holds(manifest) {
        versions.files(manifest)?
    } else {
        vec![(manifest.clone(), versions.manifest(manifest))]
    };
    Ok(files
        .into_iter()
        .map(|(digest, path)| Named {
            space,
            digest,
            path,
            owner: owner.to_owned(),
        })
        .collect())
}
