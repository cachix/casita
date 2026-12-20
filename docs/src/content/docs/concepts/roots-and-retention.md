---
title: Roots & Retention
description: What keeps an object graph available and how roots change safely.
---

A `RootName` is a validated hierarchical name pointing to one `ObjectKey` in
one repository. Setting or replacing a root commits a new repository revision.
The root retains its target and every object reachable through verified
forward links.

Removing a root makes that graph eligible for collection if no other root or
active hold still needs it. Shared blobs and chunks remain while another live
graph references them. Roots are permanent by default. On a local repository,
an application can mark a root evictable for disk-pressure collection, which
releases least recently used evictable roots when space is low. This is useful
for rebuildable artifacts; Git histories and releases can remain permanent.
The policy is repository metadata and does not change the root record's frozen
encoding.

## Keep selected revisions of a log

A Merkle node can identify both children even when a reader keeps only one
path through the tree. Store the ordered child keys in the node's payload.
Include only dependencies that every reader must have in its verified forward
links. An optional key in the payload acts as a weak reference. The application
can look it up and must handle its absence.

Each repository can keep a different path by publishing a separate
[linked object](../../guides/custom-formats/#retain-optional-references-locally)
under a local root. Link to the checkpoint, the selected revision and any
intermediate nodes. Replacing the selection leaves the checkpoint unchanged.
Collection can reclaim the previous selection and anything it alone retained
once active holds end.

Recursive sync and Casitar follow verified links. Select the checkpoint to
share just its required graph, or select the local root to share the
chosen path too.

## Active operations also retain data

Mutation sessions protect staged payloads during publication. The current
writer retains published objects until the next successful rotation or until
the session is dropped. Publish a root or acquire a retention hold before
either event to keep unrooted objects live.

A retention hold keeps the snapshot it read usable while other
writers and collection proceed. Collection preserves these pinned lifetimes
while removing unrelated garbage.

A snapshot hold covers records created through its metadata generation. It
does not retain unrelated records published later. Creation generations are
repository bookkeeping, not part of an object's content identity. See
[Garbage Collection](../garbage-collection/) for the full collection sequence.

## Conditional publication

Scripts can use `root set NAME TARGET --if-absent` to claim an unregistered
name, or `root set NAME TARGET --if-target KEY` to replace a value they read
earlier. A failed condition changes neither the root nor its retention policy
and exits nonzero. See [`root set`](../../reference/cli/#root-set).

`MutationSession::publish_if_roots_match` can publish staged objects and root
changes only while every watched name still has its expected target, including
expected absence. An unrelated state change is retried; a watched name change
returns `RootMismatch` without publishing those logical changes.

This protects a service from overwriting a root that changed since it was read.
The service still needs to control who may write its names. The check compares
the current target, not the name's full history: after removal, a delayed
create may succeed again. To reject that replay, advance an owner fence root
in the same commit. See [Share an S3 Repository Across Owners](../../guides/s3-multi-owner/)
for an example.

Roots and revisions have meaning within one repository. `sync --root` installs
the selected source value at the destination after verification; it does not
order concurrent changes across repositories. Applications needing a merge
policy must provide one.
