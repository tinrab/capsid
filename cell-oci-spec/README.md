# Cell OCI models

Cell owns this implementation of OCI image, distribution, and runtime data.
The crate has no dependency on `oci-spec`, an upstream checkout, or network
access at build time. The selected standards and their source identities are
recorded in `tests/spec/sources.json`.

Wire structs expose public fields. Serde checks shape and checked primitives.
Use `json::from_slice` for decoding with semantic validation, and call `validate`
after editing a struct. Runtime operations additionally require an explicit
target platform and lifecycle stage. No check inspects the host or starts a VM.

Unknown properties are retained in `extensions`. Unknown vocabulary values do
not imply that a runtime supports them. Cell's Linux/amd64, digest-verification,
network, and registry routing policies remain in their respective callers.

The generated models come from checked-in specification bindings. Regenerate
with `uv run --no-project --python 3.13 python cell-oci-spec/tools/generate_models.py`.
Pass `--check` to detect drift without writing files. Field-specific validation
and parsing are handwritten. Standards changes require an explicit source and
checksum update, a coverage review, and tests.

```rust
# #[cfg(feature = "image")]
# fn example() -> Result<(), Box<dyn std::error::Error>> {
use cell_oci_spec::{DescriptorSize, json};
use cell_oci_spec::image::{Descriptor, MediaType};

let digest = format!("sha256:{}", "a".repeat(64)).parse()?;
let descriptor = Descriptor::new(
    MediaType::ImageManifest,
    digest,
    DescriptorSize::try_from(4096)?,
);
let bytes = json::to_vec(&descriptor)?;
let decoded: Descriptor = json::from_slice(&bytes)?;
assert_eq!(descriptor, decoded);
# Ok(())
# }
```

The `image`, `distribution`, and `runtime` features are independent and enabled
by default. Shared digests and descriptor sizes also work without those features.
Distribution referrers responses use `image::ImageIndex` when both features are
enabled. Docker reference defaults belong to Cell's registry adapter.

Use `runtime::Spec::new` to start a configuration without an implicit process,
root, hostname, capabilities, or mounts. Set those fields explicitly, then call
`validate_for(TargetPlatform, Stage)`. VM configuration data does not configure
Firecracker or grant hardware access.

Run the complete feature matrix with
`uv run --no-project --python 3.13 python cell-oci-spec/tools/check.py --offline`.
Tests include every generated field, offline schemas, malformed inputs, property
checks, and Cell's pre-port saved resolutions. See [provenance](PROVENANCE.md)
for the baseline and corrections. This is a model and document-validation
library, not an OCI-certified executing runtime or registry server.
