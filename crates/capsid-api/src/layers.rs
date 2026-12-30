use capsid_artifact::ImageBlobs;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_image::Addition;
use capsid_model::image::Image;
use capsid_preparation::Staging;

// Puts another layer, whose blob is in `staging`, on top of `base`, and stores
// what the new image needs beside the base's blobs.
pub(crate) fn compose(
    root: &StateRoot,
    staging: &Staging,
    base: &Image,
    addition: &Addition<'_>,
) -> Result<Image> {
    let blobs = ImageBlobs::of(root);
    blobs.require(base)?;
    let id = capsid_image::extend(&blobs.files(), base.id(), addition, &staging.blobs()?)?;
    let image = staging.check(&id, base.layers.clone())?;
    staging.publish(&image)?;
    Ok(image)
}
