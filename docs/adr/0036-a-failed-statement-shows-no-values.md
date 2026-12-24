# A failed statement shows no values

Amends ADR 0005, which keeps the driver out of Grimm's API but let its exceptions through, and extends to failures what ADR 0009 holds for signals.

When a statement of the Postgres store fails, the store raises a `StatementFailure` in place of the driver's exception. It holds the name and code of Postgres's error, the names of the constraint, column and table it concerns, where in Postgres's source it was raised, and the SQL with its placeholders. It holds none of the values involved and has no cause.

An application logs its exceptions, and may answer a request with one. Skunk's exceptions print the statement's arguments, and the row it was reading if it couldn't decode it. Postgres's own error quotes values too: `DETAIL` shows the row a constraint refused or the key a unique index already has, and the message itself quotes text it can't read as a number, a date or a `uuid`. So an event, a row or a personal value could end up in a log, where erasing the subject doesn't reach it, and so could the encryption keys that the key store writes.

The translation wraps every session where the store's pool hands it out, which is the only way the store connects. So it covers `BEGIN` and `COMMIT`, where a deferred constraint fails, and every statement added later, without any of them having to do anything.

We chose this over:

- **Marking every encoder as `redacted`.** One that is added later and forgotten leaks. It also covers neither the row the driver couldn't decode nor anything Postgres quotes.
- **Skunk's `RedactionStrategy.All`.** It is a single setting, but Skunk ignores it when Postgres refuses an argument while it is bound, as it does for text with U+0000, and it too leaves decoded rows and Postgres's texts as they are.
- **Keeping Postgres's message and dropping only `DETAIL`.** Postgres doesn't tell a message that quotes a value from one that doesn't. The error's code, the names and the place in Postgres's source say what went wrong without it.

## Consequences

- Skunk's extractors, such as `SqlState.UniqueViolation`, no longer match what a store raises. `StatementFailure.code` holds the same SQLSTATE.
- A lost connection still raises what the driver or the JVM raises, since those hold no values. So does a connection that can't be opened, whose error names the user and the database.
- Where a store records a failure by its exception's class (ADR 0024), a failed statement is now a `StatementFailure`, whatever the reason.
- Postgres still writes the message, `DETAIL` and the statement to its own log. `docs/operations.md` says how to find a failure there and how to keep values out of it.
- Skunk's spans record its exceptions before the store translates them. The store gives Skunk a tracer that does nothing (ADR 0012), and one that does something has to keep the values out first.
- What the application's own code raises inside a store, such as a handler of a read model, is passed on as it is.
