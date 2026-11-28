# Inline delivery is catch-up inside the append

Superseded by ADR 0010.

An inline read model is not maintained by folding only the events an append writes. Inside the append, under the store-wide lock, the backend runs the same catch-up an asynchronous read model runs. For each inline read model that handles at least one of the appended event types, it reads that read model's events after its checkpoint, then the appended events, folds them, and writes the rows and the checkpoint. We chose this over folding only the new events because during a rolling deploy or a rollback, nodes running different code append to the same store, and each knows only its own version of a read model. If an append folded only its own events, an event written by a node that doesn't know a version would be missing from that version for good. With catch-up inside the append, the next append from a node that knows the version applies the missing events first, so both versions stay correct and no node needs to know what code the others run.

## Consequences

- Every read model has a checkpoint, inline ones included. Catch-up becomes the single delivery mechanism, and inline is catch-up triggered by an append.
- Every append pays one indexed read per touched inline read model, under a lock it already holds. Normally the read returns nothing.
- A node reads its own writes from an inline read model. A write from a node running other code shows up at the next append that touches the read model, or when a node starts and brings its declared versions up to the head.
- A fold that fails on an event committed by a node that doesn't declare its version fails every append that touches that version, for every row, and stops nodes that declare it from starting. This can only happen while versions are mixed, because a node that declares the version rolls such an event back. A rollback ends it. We accepted this over stalling the version and letting appends through.
