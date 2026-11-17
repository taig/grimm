# Grimm

An event sourcing library built on Dynamic Consistency Boundaries: applications declare their domain as data, and storage is an interpreter supplied at the edge.

## Language

### Events and the store

**Event**:
An immutable fact that happened in the domain, made of an event type, data, and tags.
_Avoid_: Message, change, record

**Event Type**:
The name that classifies an event and selects the shape of its data.
_Avoid_: Kind, event name, discriminator

**Tag**:
A key and value attached to an event that names a domain entity or concept the event concerns, such as `Organization:42`.
_Avoid_: Stream, stream id, label, aggregate id

**Event Store**:
The single, append-only, totally ordered sequence of all events of one bounded context.
_Avoid_: Stream, log, journal

**Sequence Position**:
The unique place of an event in the event store's total order.
_Avoid_: Offset, version, revision, global position

### Consistency

**Query**:
A selection of events, given as query items combined with OR.
_Avoid_: Filter, stream selector

**Query Item**:
One clause of a query: an event matches it when its type is one of the item's event types and it carries all of the item's tags.
_Avoid_: Criterion

**Append Condition**:
A query, plus an optional sequence position, that makes an append fail when any matching event exists after that position.
_Avoid_: Expected version, precondition, lock

**Consistency Boundary**:
The set of events a decision depends on, defined per decision by its query rather than fixed in advance.
_Avoid_: Aggregate, stream

### Deciding and reading

**Command**:
A request to change the domain, which is either rejected or answered with new events.
_Avoid_: Action, request, mutation

**Projection**:
A fold that computes state from events, given as an initial state and a handler per event type it consumes.
_Avoid_: Event interpreter, reducer, event handler, evolver

**Decision Model**:
The transient state a command is decided against, built by projections from the events its query selects.
_Avoid_: Aggregate, write model, state

**Read Model**:
Durable state kept up to date by a projection so the application can answer queries.
_Avoid_: View, query model, materialized view
