use std::io::{self, Read};

use capsid_model::image::{Image, Layer, ObjectSpec};
use capsid_oci_spec::image::{Descriptor, ImageConfiguration};
use capsid_protocol::{ContentDigest, HashingReader};

use crate::{
    Blobs, Error, MAX_EXPANDED_BYTES, MAX_FILES, MAX_SOURCE_BYTES, Result, archive,
    defaults::image_defaults,
    error::Limit,
    metadata, platform,
    root::LayerFile,
    selection::{self, LayerEncoding},
};

// What is in the layers read so far.
#[derive(Debug, Default)]
struct Contents {
    bytes: u64,

    files: u64,
}

// Reads the image `id` whose blobs are in `blobs`, and compares each blob with
// its digests. The layers that `known` has were read before, and may be missing.
pub fn check(blobs: &Blobs, id: &ContentDigest, known: &[Layer]) -> Result<Image> {
    let (manifest, descriptor) = blobs.manifest(id)?;
    let configuration: ImageConfiguration = selection::decode(blobs, &manifest.config)?;
    selection::check_configuration(&configuration, &manifest)?;
    if !platform::configuration_matches(&configuration) {
        return Err(Error::unsupported("the image isn't for Linux on amd64"));
    }

    let mut contents = Contents::default();
    let mut layers: Vec<Layer> = Vec::with_capacity(manifest.layers.len());
    for (layer, diff_id) in manifest.layers.iter().zip(&configuration.rootfs.diff_ids) {
        let encoding = encoding(layer)?;
        let blob = object(layer)?;
        let diff_id = ContentDigest::try_from(diff_id)?;
        let earlier = known.iter().chain(&layers).find(|earlier| {
            earlier.blob == blob
                && earlier.diff_id == diff_id
                && (encoding == LayerEncoding::Tar) == (diff_id == blob.digest)
        });
        let layer = if let Some(earlier) = earlier {
            contents.add(earlier.expanded_bytes, earlier.files)?;
            earlier.clone()
        } else {
            let file = blobs.open(layer, MAX_SOURCE_BYTES)?;
            let (expanded_bytes, files) =
                read_layer(encoding.decode(file), &diff_id, &mut contents)?;
            Layer {
                blob,
                diff_id,
                expanded_bytes,
                files,
            }
        };
        layers.push(layer);
    }

    Ok(Image {
        manifest: object(&descriptor)?,
        configuration: object(&manifest.config)?,
        layers,
        defaults: image_defaults(&configuration)?,
    })
}

// Opens the layers of a checked image, bottom first.
pub fn open_layers(blobs: &Blobs, id: &ContentDigest) -> Result<Vec<LayerFile>> {
    let (manifest, _) = blobs.manifest(id)?;
    manifest
        .layers
        .iter()
        .map(|layer| {
            Ok(LayerFile {
                file: blobs.open(layer, MAX_SOURCE_BYTES)?,
                encoding: encoding(layer)?,
            })
        })
        .collect()
}

fn encoding(layer: &Descriptor) -> Result<LayerEncoding> {
    LayerEncoding::of(&layer.media_type)
        .ok_or_else(|| Error::invalid("unsupported layer media type"))
}

fn object(descriptor: &Descriptor) -> Result<ObjectSpec> {
    Ok(ObjectSpec {
        digest: ContentDigest::try_from(&descriptor.digest)?,
        bytes: descriptor.size.get(),
    })
}

impl Contents {
    fn add(&mut self, bytes: u64, files: u64) -> Result<()> {
        self.bytes = self.bytes.saturating_add(bytes);
        self.files = self.files.saturating_add(files);
        if self.bytes > MAX_EXPANDED_BYTES {
            return Err(Error::Limit(Limit::ExpandedBytes));
        }

        if self.files > MAX_FILES {
            return Err(Error::Limit(Limit::LayerFiles));
        }
        Ok(())
    }
}

// Reads a layer's tar to its end, and returns its size and how many files it
// has.
fn read_layer(
    source: impl Read,
    expected: &ContentDigest,
    contents: &mut Contents,
) -> Result<(u64, u64)> {
    let available = MAX_EXPANDED_BYTES - contents.bytes;
    let mut source = HashingReader::new(source.take(available + 1));
    let mut declared = 0u64;
    let mut files = 0u64;
    archive::visit(&mut source, |entry, _body| {
        metadata::validate(entry)?;
        contents.add(0, 1)?;
        files += 1;
        declared = declared.saturating_add(entry.size);
        if declared > available {
            return Err(Error::Limit(Limit::ExpandedBytes));
        }
        Ok(())
    })?;
    io::copy(&mut source, &mut io::sink()).map_err(Error::input)?;
    let bytes = source.length();
    contents.add(bytes, 0)?;
    if source.digest() != *expected {
        return Err(Error::invalid(
            "a layer's content differs from the digest in the image's configuration",
        ));
    }
    Ok((bytes, files))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use capsid_core::{len_u64, testing::Result};
    use capsid_oci_spec::{
        image::{Descriptor, ImageManifest, MediaType},
        json,
    };
    use capsid_protocol::ContentDigest;
    use tar::{Builder, Header};

    use super::check;
    use crate::{Blobs, layout::descriptor};

    fn layer(content: &[u8]) -> Result<Vec<u8>> {
        let mut header = Header::new_ustar();
        header.set_mode(0o644);
        header.set_size(len_u64(content.len()));
        let mut archive = Builder::new(Vec::new());
        archive.append_data(&mut header, "file", content)?;
        Ok(archive.into_inner()?)
    }

    // An image with one layer, whose configuration says that the layer unpacks to
    // `diff_id`.
    fn image(blobs: &Blobs, layer: Descriptor, diff_id: &ContentDigest) -> Result<ContentDigest> {
        let configuration = serde_json::json!({
            "architecture": "amd64",
            "os": "linux",
            "rootfs": {"type": "layers", "diff_ids": [diff_id]},
        });
        let configuration =
            blobs.write(MediaType::ImageConfig, &serde_json::to_vec(&configuration)?)?;
        let manifest = ImageManifest::new(configuration, vec![layer]);
        let manifest = blobs.write(MediaType::ImageManifest, &json::to_vec(&manifest)?)?;
        Ok(ContentDigest::try_from(&manifest.digest)?)
    }

    #[test]
    fn test_a_layer_that_differs_from_either_digest_is_refused() -> Result {
        let directory = tempfile::tempdir()?;
        let blobs = Blobs::new(directory.path());
        let (content, other) = (layer(b"content")?, layer(b"another")?);
        let digest = ContentDigest::of(&content);
        let named = || descriptor(MediaType::ImageLayer, &digest, len_u64(content.len()));

        fs::write(blobs.path(&digest), &content)?;
        let sound = image(&blobs, named()?, &digest)?;
        assert_eq!(check(&blobs, &sound, &[])?.layers[0].files, 1);

        let unpacks_to_other = image(&blobs, named()?, &ContentDigest::of(&other))?;
        assert!(check(&blobs, &unpacks_to_other, &[]).is_err());

        fs::write(blobs.path(&digest), &other)?;
        assert!(check(&blobs, &sound, &[]).is_err());
        Ok(())
    }
}
