# A store answers with a row as a command left it

Implements #157.

A caller often answers with what its command changed: the agenda after a registration. It executed the command and then read the row, which are two moments, and another command can come between them. If the registration was cancelled right after it was recorded, the caller answered "created" with an agenda that doesn't hold the session.

A caller now names the command it reads after:

```scala
store.execute(registerForSession)(input, metadata).flatMap:
  case Right(accepted) => store.get(MyAgenda, user, after = accepted)
```

An append folds its events into every inline read model that handles one of them, under the store-wide lock. It used to drop the rows once they were written. `Accepted` now keeps them, and `get` answers from them. A row that the command folded nothing into is read as `get` reads it otherwise, and so is every row after a command that recorded nothing: whatever is found then, nothing of the command is missing from it.

## Why the store answers this and not the reply

`decide` returns the reply before its events are appended. To answer with the new state, it would have to work that state out itself, which repeats the projection's handlers. What a projection takes from an event's position, id or time isn't known by then at all. The store has the state already, folded by the projection itself.

We considered and rejected:

- **A reply made from the state after the events,** as Pekko has it with `thenReply`. Scenarios would cover it. But that state is the one of the command's decision model, so a command would have to read whatever it answers with, and everything it reads widens its consistency boundary. A later read step is also keyed by what the earlier ones found (ADR 0034), which the command's own events may change.
- **Letting the caller read inside the append.** It could read any row, but every other append would wait for it.
- **Reading the row as of the command's position.** A read model keeps only the current state of a row, so the store would have to fold the row's events again on every such read.

## Consequences

- **An append sends the same statements** and holds the lock for as long as before. A row that is answered from the command takes no statement at all.
- **Only an inline read model has such rows.** For an async one, `get` with `after` doesn't compile. A caller awaits the command's position and reads the row as it is then.
- **It answers one row.** An answer made of several rows still reads those that the command didn't change afterwards, so they can be of a later moment. `getAll` and lookups don't take `after`: which rows a lookup matches is decided by the backend, over all of them.
- **An erasure doesn't reach what a caller holds.** `Accepted` holds the rows with their personal values in clear, as its envelopes hold those of its events. Someone erased since still reads revealed in them, for as long as the caller keeps the value. So it is for answering the command, not for keeping. The rows are no part of what `Accepted` prints or compares.
- **`Accepted` takes more memory:** the state of every inline row the command changed, whether anyone asks for it or not. The append had them in memory anyway, and they are decoded only once they are asked for.
- **Only a store makes an `Accepted`.** Its constructor and its `copy` are no longer public, as the rows can come from an append alone. It still matches as before, by its reply, its events and its position.
