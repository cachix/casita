---
title: Capture and Restore a Filesystem Tree
description: Import, inspect, retain, refresh, and safely materialize a canonical filesystem graph.
---

This workflow turns one directory into a verified immutable graph, gives it a
durable name, and restores the exact graph later.

## Import and retain the tree

### CLI

```console
$ casita --repository ./cache import ./project --root projects/demo
```

Directories select the filesystem importer automatically. The command prints the resulting `casita.directory.v1` key. The named root
retains that directory and every object reachable through its verified links.

Imports normally reuse an earlier file result when device, inode, size, and
timestamps are unchanged. Force every file to be reread when that assumption
does not suit the source:

```console
$ casita --repository ./cache import ./project \
    --root projects/demo --filesystem-rehash
```

### Rust

`FilesystemImport` publishes the tree and its root in one operation. Use
`FilesystemImport::new(...).reread(true)` when every regular file must be read and hashed again.

```rust
# async fn example() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use casita::{Repository, RootName};

let repository = Repository::local("./cache").await?;
let root = RootName::try_from("projects/demo")?;
let tree = repository.import(casita::import::FilesystemImport::new("./project", root)).await?;

println!("{tree}");
# Ok(())
# }
```

## Inspect the graph

```console
$ casita --repository ./cache root ls projects
$ casita --repository ./cache object show casita.directory.v1:...
$ casita --repository ./cache tree list casita.directory.v1:...
$ casita --repository ./cache cat casita.blob.v1:...
```

`object show` exposes the logical key, physical payload, exact forward links,
and closure status. `tree list` interprets a canonical directory; `cat` writes
a blob's bytes to standard output.

To compare two imports, save their directory keys in the shell variables
`old` and `new`, then choose an output format or request a full audit.

```console
$ casita --repository ./cache tree diff "$old" "$new"
$ casita --repository ./cache tree diff "$old" "$new" --json
$ casita --repository ./cache tree diff "$old" "$new" --audit
```

The recursive diff reports added and removed paths, changed file contents or
executable bits, symlink targets, and entry-kind changes without materializing
either tree. `--json` emits one change per line for scripts.

By default, Casita compares stored file digests and trusts previously verified
trees. Add `--audit` to reread and verify every reachable payload before the
comparison, even when the keys match. Keep both snapshots under named roots
if they must remain available across garbage collection.

## Restore safely

```console
$ casita --repository ./cache checkout casita.directory.v1:... ./restored
```

The destination must be absent or empty. Checkout first builds a sibling staging
directory on the destination filesystem, then renames it into place. It either
recreates the graph's exact names or fails without a partial checkout; this
catches case-folding, Unicode-normalization, and native-name conflicts on the
actual target filesystem. Checkout uses handle-relative writes so a path
component swapped for a symlink during materialization cannot redirect writes
outside the destination. Stored symlinks are recreated rather than followed.

Successful checkout creates an `auto/checkout/...` root by default. Use
`--no-root` only when another root already retains the graph or the restored
copy is intentionally disposable. Checkout does not flush the restored tree
to stable storage. If power loss interrupts persistence, remove the incomplete
tree and check out the retained graph again.

## Restoring a tree elsewhere

Casita stores a symlink's target path as written. Importing the link does
not read or retain the file it points to.

Consider a build that puts a library in `deps/` and links to it from `output/`.

```text
build/
├── deps/
│   └── runtime.so
└── output/
    └── runtime.so -> ../deps/runtime.so
```

Importing `build/` captures both the link and the library. Importing only
`build/output/` captures the link alone. After checkout, the link may be
broken or resolve to a different file on the destination machine.

Absolute paths embedded in executables, scripts, and generated configuration
can introduce similar dependencies.

Before distributing an artifact, check that it works outside the build environment.

- Include required files in the imported tree and use relative paths within it.
- Provision external dependencies explicitly at the destination.
- Test the restored application with the original build directory unavailable.

A successful checkout guarantees that the stored tree was restored. Running
the application also requires a compatible environment. See
[Run Applications from Casita](../run/).

## Release data deliberately

```console
$ casita --repository ./cache root rm projects/demo
$ casita --repository ./cache gc --dry-run
$ casita --repository ./cache gc
$ casita --repository ./cache fsck
```

Removing a name only makes its unshared closure eligible for collection. The
dry run shows what a real collection would remove.

Read [Imports](../../concepts/imports/) for cache assumptions,
[Roots and Retention](../../concepts/roots-and-retention/) for liveness, and
the [CLI Reference](../../reference/cli/) for exact syntax.
