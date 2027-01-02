# A store folds its read models inside a backend's transactions

Amends ADR 0024, which makes `catchUp` a backend operation that holds the checkpoint's compare-and-set, and ADR 0031, which keeps it as "the one swap that folds rows in the same commit". Continues ADR 0030 and ADR 0031 in narrowing the `Backend` port to storage that decides nothing. Amended by ADR 0035, which replaces `get` on the port with `rows`, a read by several keys. Amended by ADR 0044, which has an appending transaction read the registry, for an import. Amended by ADR 0045, under which a transaction's `rows` and `advance` take several read models, and `advance` writes their rows as well. Amended by ADR 0048, which has a transaction record what event types are tagged by. Extended by ADR 0053, which has a backend count the rows that a lookup matches. Extended by ADR 0055, which has it count them by the elements they hold. Amended by ADR 0056, under which `register`, `swap`, `replace` and taking the runner lock are operations of a transaction, too, each of which first reads which tenure the store is in. Amended by ADR 0057, under which only a takeover can `replace`, a transaction can also `index` and `discard` a read model version, and a backend has a lock for the node that builds. Amended by ADR 0058, under which a backend knows its nodes: which of them builds, and which have a store open. Amended by ADR 0059, under which a backend says whether its own tables are outdated and answers the tenure even then, and a takeover can migrate them. Extended by ADR 0065, under which a transaction writes, swaps and deletes the entries of what a runner took, and a backend lists them. Amended by ADR 0066, under which taking the runner lock is no operation of a transaction anymore, and no write: a node holds it with its connection. Extended by ADR 0067, under which a node says that something may have been appended. Extended by ADR 0071, ADR 0073 and ADR 0074, under which a backend answers what a job may start, how much is due, and what a status shows of a runner.

A backend no longer appends with inline delivery, catches up or rebuilds: the store does, once, for every backend. The `Backend` port drops `append`, `catchUp`, `rebuild` and `committedHead` and offers two transactions instead:

- `transaction(body)` runs `body` against a `Backend.Transaction` and commits all of it or none of it.
- `appending(body)` does the same while it holds the store-wide lock, and only its transaction can insert events.

A transaction offers storage and nothing else:

- `head`: the position of the last event.
- `events(query, after, upTo, limit)`: the events `query` selects, in position order, as they are stored.
- `insert(events, condition)`, appending only: the events stored at their new positions, or `Backend.Conflict` if the condition selects an event. An id that is stored already or occurs twice is a `Defect.DuplicateId`.
- `rows(readModel, keys)`: the rows of a read model version at those keys.
- `write(readModel, rows, overwrite)`: upserts the rows. A row is written over a stored one only if its position is above the stored row's (the fold-once rule), unless `overwrite`, as a rebuild's rows are.
- `advance(readModel, to)`: moves the version's checkpoint to `to`, unless it is past it already. An append uses this.
- `move(readModel, from, to)`: moves the version's checkpoint from `from` to `to` and clears its failure. It writes nothing and returns false if the checkpoint isn't `from`, or if the version isn't registered. Two transactions that move one version's checkpoint take turns: the second waits for the first to commit, and then finds the checkpoint moved.

Over these, one store-side module, `Commits`, owns four operations:

- An append, with its inline delivery.
- A catch-up, as ADR 0024 orders it: refuse an `upTo` past the head or a batch below one, read the batch, `move` the checkpoint, then reveal, fold and `write`.
- A rebuild: fold the rows outside the lock, up to a head, then fold the tail inside `appending` and `write` it with `overwrite`.
- The committed head: `appending(_.head)`.

The store also runs the reveal pass, so `Backend.Factory.open` no longer takes it.

## Why

Before this, both adapters spelled out the same three algorithms, and they had already drifted:

- A rebuild picked the events of its rows by their routes in memory, but by a tag query in Postgres.
- A catch-up of an unregistered version threw in memory, but returned nothing in Postgres.

The rules every catch-up follows (`Backend.refusal`, `Backend.reached`, reveal before fold, reveal only when something folds) held only because each adapter remembered to call a helper. The conformance suite had to test sixteen operations to catch the drift, and a test that interfered with one of them forwarded all sixteen. With the algorithms above the seam, each rule is written once, and an adapter has nothing to get wrong but storage.

## Alternatives

We chose this over three alternatives.

- **A shared base class.** The adapters would implement the same primitives as template methods under a shared base. The seam would stay sixteen operations wide, and tests and test doubles would still cross it there.
- **Writes declared as data, a plan each backend interprets.** A fold reads rows between writing events and writing rows, and which rows it reads depends on what it folds, so the plan would be a program: an interpreter per backend for what a transaction handle already gives.
- **One transaction with a flag for the lock.** That would let `insert` run without the store-wide lock. With two entry points, inserting is only possible under the lock.

## Consequences

- **What stays the same.**
  - Rows and checkpoint still move in one commit.
  - A stale caller of a catch-up still writes nothing, and catch-ups of one version still take turns. Both now hold through `move`.
  - Inline delivery still happens in the append's commit: the store opens the transaction.
- **`swap` stays** for registrations outside a transaction, and still refuses to move a read model version's checkpoint (`Backend.unswappable`). Inside a transaction, `advance` and `move` move it together with the rows the store writes.
- **A rebuild selects its events one way:** by a tag query over the kept-by tag types of the rows it rebuilds, folded only into those rows.
- **A catch-up of an unregistered version** writes nothing and returns nothing, as a `move` that finds no registration does.
- **Postgres:**
  - A transaction is one database transaction. `appending` takes the store-wide advisory lock under the lock timeout, as an append does now.
  - A catch-up's transaction takes no store-wide lock. `write`'s fold-once condition is what keeps a catch-up racing an append from folding an event twice, as now.
  - The reveal pass still reads keys through the key store's own pool (ADR 0005).
- **Memory:**
  - Both transactions take the store-wide lock.
  - A transaction works on its own copy of the state.
  - At commit it applies its own changes to the current state, never a stale copy, so a runner lock taken meanwhile survives the commit.
- **The conformance suite:**
  - It tests append, catch-up and rebuild through the store-side module over each backend, with the assertions it has now.
  - It tests separately what that module can't observe: a transaction that fails leaves nothing, two `move`s from the same checkpoint take turns, and `write` keeps the fold-once rule.
  - `Forwarding` forwards the narrow port, and a test that races an append interferes with `appending`.
- **Lookups and reads are unchanged:** `get`, `lookup`, `versions`, `register` and `replace` stay on the port as they are, until ADR 0035 replaces `get` with `rows`.
