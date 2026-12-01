# aetelier-entrepot

Object-store transport for aetelier collectors: signed S3 access, listing,
retrieval, and archive codecs.

The module map and public surface are documented in the crate rustdoc
(`cargo doc -p aetelier-entrepot --open`).

## Usage

List a prefix and fetch every object under it, signing with
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`:

```rust,no_run
use aetelier_entrepot::{EntrepotError, ObjectSource, S3Client, S3Config};

async fn fetch_prefix(
    bucket: &str,
    region: &str,
    prefix: &str,
) -> Result<Vec<Vec<u8>>, EntrepotError> {
    let client = S3Client::new(S3Config::from_env(bucket, region)?);
    let mut bodies = Vec::new();
    for object in client.list(prefix).await? {
        bodies.push(client.get(&object.key).await?);
    }
    Ok(bodies)
}
```

`S3Config::from_env` marks every request requester-pays.
`S3Config::anonymous(bucket, region, endpoint)` reads a public bucket without
credentials. `LocalDirSource::new(root)` serves the same `ObjectSource` calls
from a directory.

Decode an archive body:

```rust
use aetelier_entrepot::codec::{decode_lz4, encode_lz4, utf8_lines};

let archived = encode_lz4(b"first\nsecond\n");
let decoded = decode_lz4("demo.lz4", &archived)?;
assert_eq!(utf8_lines("demo.lz4", &decoded)?, ["first", "second"]);
# Ok::<(), aetelier_entrepot::EntrepotError>(())
```

The `entrepot` binary that drives archive replay is declared by the
`aetelier-sdk` package, not by this crate.
