---
title: Operate a Local Repository
description: Check roots and integrity, collect unused data, and back up a coherent repository.
---

Roots tell Casita which graphs to keep. Routine operation is to inspect those
roots, preview collection, and audit integrity before making changes.

## Routine checks

```console
$ casita --repository /var/lib/casita root ls
$ casita --repository /var/lib/casita gc --dry-run
$ casita --repository /var/lib/casita fsck --audit-only
```

`gc --dry-run` computes the collection plan without deleting data.
`fsck --audit-only` checks physical payloads, logical records, and reachable
closures without running the repair pass. It can report collectible residue
or an unavailable format verifier without classifying the repository as
corrupt. Read [Errors and Integrity](../../reference/errors/) for the report
categories.

## Collect unreachable data

```console
$ casita --repository /var/lib/casita gc
```

Collection removes unreachable records, then unreferenced payloads and chunks.
Active mutations and retained readers pin the data they need while unrelated
garbage remains collectible. The local profile can also try collection when a
mutation starts on a filesystem at least 80% full. It may then release roots
explicitly marked evictable, preserving permanent roots and data held by active
operations. Explicit capacity monitoring and collection remain useful because
busy work can defer that attempt.

## Back up and restore

Back up the repository directory as one unit:

1. Stop or quiesce every process that can write, retain, or collect.
2. Copy the complete directory, including `casita.sqlite` and `blobs`.
3. Restore that complete copy, then open it and run `fsck` before relying on it.

Ordinary file copy tools do not participate in Casita's locks. A live
file-by-file copy may combine incompatible state and payload revisions. Treat
the restored copy as a separate repository; its revision tokens cannot order
changes against the original.

## Inspect the database

Do not point SQLite tools such as `sqlite3` or DB Browser for SQLite at the
`casita.sqlite` of a running repository. Such a tool does not see Casita's
multi-process coordination, and when it closes it would fold what it read into
the database file and delete the write-ahead log Casita is still writing,
silently undoing later commits. On Unix, including Linux and macOS, Casita
holds SQLite's own locks, so the tool fails with `database is locked` or `locking
protocol`. If a tool is already attached, even as an idle reader, Casita
reports the repository busy until the tool closes. Each Casita process
claims one byte in SQLite's shared lock range. Up to 509 processes can open
the same database concurrently. Handles within one process share a claim.

On macOS, running an independent SQLite client in the same process as
Casita is unsupported. Locks belong to the process, so they cannot exclude
that client. Closing any descriptor for the database releases the process's
locks until Casita takes them again. Avoid opening the live files directly.

On Windows, Casita keeps the database and WAL open without delete sharing.
This blocks deletion and renaming while those handles are open. SQLite tools
can still read, write or checkpoint the database, and a reader that outlives
Casita can remove the WAL after Casita exits. Close all SQLite tools before
starting Casita.

On all platforms, Casita checks the database and log when it opens the
repository, commits or deletes a payload. If it detects that either file
was removed or replaced, existing handles for this database in the current
process permanently reject queries, writes and payload deletions. Retained
snapshots reject fallible reads, including buffered rows and the cached
generation. The cached revision and payload catalog remain accessible.
On a `restart_required` error, restart every process using the repository.

To inspect the state, copy `casita.sqlite` together with `casita.sqlite-wal`
to another directory and open the copy. Stop every Casita process using
the repository first or take a consistent filesystem snapshot. Files copied
one after the other while Casita commits may not form a readable database.

## Choose a repository path

Casita resolves a relative repository root or database path against the
working directory once at open. An empty local root selects that directory.
Changing directories later leaves the open database, its WAL, payloads,
collector lock, pressure checks and traversal spills in their original
locations. A custom profile captures its coordination and spill directory
when you call `with_fs_coordination`.

When opening a database directly, `TursoMetadataStore::open` and
`TursoDb::open` require a disk path. They reject an empty name and names
starting with `:memory:` or `file::memory:` before creating any files.
Use `Repository::memory()` for an ephemeral repository.

The absolute Turso database path must be valid UTF-8. Even a relative name
such as `casita.sqlite` fails with `MetadataError::InvalidMetadata`
(`invalid_input`) if the working directory contains non-UTF-8 bytes. In
that case, provide an absolute UTF-8 path to the repository.

Use the same database path in every process. A hard link or symlink to
`casita.sqlite` alone gives it a different path for its WAL. Casita rejects
that second name in the same process with `invalid_input` and leaves the
original handles usable. A symlink to the whole repository directory keeps
the database and WAL together and is supported. A bind mount or renamed
directory with a different canonical path also counts as a second name.
Close all handles before moving a repository. If the original path disappears,
the next file check on an existing handle reports `restart_required`.

## Respond to a failed integrity check

Preserve the affected repository before attempting recovery. A normal `fsck`
may rebuild a corrupt Bao outboard from verified local bytes. With an
independently verified local replica, `--source` can replace a missing or
corrupt physical representation:

```console
$ casita --repository /var/lib/casita fsck --dry-run
$ casita --repository /var/lib/casita fsck --source /srv/casita-replica
```

`--dry-run` previews physical repair actions without writing. Repair never
invents object records or changes roots. For reachable missing or invalid
content that cannot be repaired from a trusted replica, restore a coherent
backup or re-import and re-sync. For collectible residue, run `gc` and audit
again. For an `Unchecked` namespace, use a build with its format verifier.

Read [Local Repository](../../reference/local-repository/) for layout and
[Garbage Collection](../../concepts/garbage-collection/) for collection order.
