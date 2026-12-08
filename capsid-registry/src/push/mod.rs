use std::path::Path;

use capsid_oci_spec::image::MediaType;
use capsid_protocol::ContentDigest;
use reqwest::{Method, Response, StatusCode, Url, header};

use crate::{
    Error, RegistrySession, Result,
    transport::{Endpoint, Payload},
};

const MAX_LOCATION_BYTES: usize = 8 * 1024;

impl RegistrySession {
    // Uploads a blob in one request unless the repository already holds it.
    pub async fn push_blob(
        &mut self,
        digest: &ContentDigest,
        path: &Path,
        size: u64,
    ) -> Result<()> {
        let blob = self.url(Endpoint::Blobs, &digest.to_string())?;
        let found = self.write(Method::HEAD, blob, None).await?;
        match found.status() {
            status if status.is_success() => return Ok(()),
            StatusCode::NOT_FOUND => {}
            status => return Err(Error::Status(status.as_u16())),
        }

        let start = self.origin.join(&format!(
            "v2/{}/blobs/uploads/",
            self.reference.repository()
        ))?;
        let started = self.write(Method::POST, start, None).await?;
        expect(&started, StatusCode::ACCEPTED)?;
        let mut upload = location(&started)?;
        upload
            .query_pairs_mut()
            .append_pair("digest", &digest.to_string());
        let finished = self
            .write(Method::PUT, upload, Some(Payload::File(path, size)))
            .await?;
        expect(&finished, StatusCode::CREATED)
    }

    // Puts the manifest under the session reference's tag, after its blobs,
    // and returns its digest.
    pub async fn push_manifest(
        &mut self,
        manifest: &[u8],
        media_type: &MediaType,
    ) -> Result<ContentDigest> {
        if self.reference.digest().is_some() {
            return Err(Error::Invalid("push an image to a tag, not a digest"));
        }

        let url = self.url(Endpoint::Manifests, self.reference.selector())?;
        let response = self
            .write(
                Method::PUT,
                url,
                Some(Payload::Bytes(manifest, media_type.as_str())),
            )
            .await?;
        expect(&response, StatusCode::CREATED)?;
        Ok(ContentDigest::of(manifest))
    }
}

fn expect(response: &Response, status: StatusCode) -> Result<()> {
    if response.status() != status {
        return Err(Error::Status(response.status().as_u16()));
    }
    Ok(())
}

// Where the registry takes the upload; it may be on another origin, which
// then gets no token.
fn location(response: &Response) -> Result<Url> {
    let value = response
        .headers()
        .get(header::LOCATION)
        .ok_or(Error::Invalid("blob upload has no location"))?
        .to_str()?;
    if value.len() > MAX_LOCATION_BYTES {
        return Err(Error::Limit("the upload location byte limit"));
    }
    Ok(response.url().join(value)?)
}

#[cfg(test)]
mod tests;
