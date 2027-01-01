# The event model is one value; types check what they know, validation checks the rest

Amended by ADR 0064: a read model with lookups is an object, and its lookups are its vals, so Scala keeps their names distinct and apart from its members. Amended by ADR 0068: jobs are part of the event model, and `validate` checks what they refer to, as it does for automations.

An application declares its bounded context as one `EventModel` value: its event set, constraints, commands, read models and automations. Projections, decision models and ports are reached through what references them. The pure interpreter, the in-memory store, the Postgres store and the scenario runners all interpret this one erased value. The typed declarations are thin wrappers that carry its types. We chose this over deriving separate forms from the typed declarations (a `ProjectionDef` for the backends, an export graph, a scenario encoding, four fingerprint rules), because each new feature then had to be added to every form and kept in sync with them. One value interpreted by both stores is also the most direct way to keep the in-memory store's guarantees identical to Postgres's.

An illegal model fails to compile wherever the types carry the information needed to reject it. Some rules only the values know, and `EventModel#validate` checks those. `Store` acquire calls it, and so does every scenario runner, so such a mistake fails the first test run instead of production.

## Consequences

- At compile time:
  - event type and command names are unique per kind (literal types, as `Events` already does)
  - versions are contiguous (literal ints)
  - a read model's lookup names are distinct and none is named like one of its members (ADR 0064)
  - `store.execute` accepts only commands of its model (`Store[F, model.type]`)
  - `await` accepts only asynchronous read models
  - `runners(…)` requires every port to be bound
  - a tag can't select a `Personal` value
  - `emits`, `rejects`, the state of a decision model and its bindings type the functions the application writes
- `validate` checks:
  - unique names of decision models reached only through nesting
  - unique names of the lookups of a read model that one `val` of its object holds (ADR 0064)
  - that each constraint path is a tag selector its event type declares
  - that every personal value names a subject its event type carries as a tag
- A read model's fingerprint is a hash of the part of the model it depends on, so it can't drift from the declaration.
- A projection's handler may take the key it folds for, `(state, event, key)`, because an event can carry several values of the projection's kept-by tag type.
- Encoding the model as JSON, for an export, is a later addition and needs no new representation.
