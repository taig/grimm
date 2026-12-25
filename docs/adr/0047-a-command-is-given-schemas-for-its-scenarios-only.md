# A command is given schemas for its scenarios only

Amends #11 and #54, under which every command is declared with a schema of its input and one of its reply.

Nothing that executes a command reads either schema. The input arrives as a value and the reply leaves as one, and neither is stored. Only a scenario holds them as JSON, so an application that has none for a command wrote two schemas that nothing used. The other reason for them was an export of the event model, which ADR 0012 left out.

A command is now declared with the type of its input alone. The type of its reply follows from `decide`:

```scala
val rename = command[Rename]("Rename").reads(…).emits(renamed).rejects(…).decide: (input, state, _, _) => …
```

A command that has scenarios ends its declaration with both schemas, or with that of its input if its reply is `Unit`:

```scala
  .schemas(input = …, reply = …)
```

That makes it a `Command.WithSchemas`, and `scenario` takes nothing else. A scenario of another command doesn't compile, and the message says what is missing. A reaction scenario holds neither the input nor the reply of the command its automation issues, so that command needs no schemas.

We chose this over:

- **Giving the schemas to the scenarios.** A stored scenario names its command, and is read back against the event model alone. So the event model has to lead from that name to the schemas.
- **Finding them as givens where a scenario is built.** That is no help to a stored scenario either.
- **A type parameter of `Command` that says whether it has them.** Everything that takes a command would have to name it, and only scenarios care.

## Consequences

- **An event model doesn't say what a command without scenarios takes and answers.** Whatever wants to show that needs the schemas first.
- **A stored scenario of a command that has lost its schemas is refused** as it is read back, as one of a command that the event model doesn't hold.
- **A store executes a command whether it has schemas or not.** Its proof that the command is one of the event model's leaves them out, so a command and the same one with its schemas on top are one to it, unless the schema widens the reply.
- **`decide` alone settles the type of the reply,** so `Some(member)` in it makes for a reply of `Some`. The schema may be one of a wider type, such as `Option`, which is then the command's.
