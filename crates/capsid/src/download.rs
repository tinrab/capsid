use std::path::Path;

use capsid_core::Scratch;
use capsid_error::Result;
use tokio::fs::File;

// Writes `file` through a partial file beside it, so a failed download leaves
// what was there.
pub(crate) async fn into_file<T>(
    file: &Path,
    fetch: impl AsyncFnOnce(&mut File) -> Result<T>,
) -> Result<T> {
    let mut partial = file.as_os_str().to_owned();
    partial.push(".partial");
    let partial = Scratch::new(partial);
    let mut writer = File::create(partial.path()).await?;
    let fetched = fetch(&mut writer).await?;
    writer.sync_all().await?;
    partial.persist(file)?;
    Ok(fetched)
}
