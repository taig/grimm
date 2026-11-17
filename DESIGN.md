# Grimm — design notes

An Event Sourcing / CQRS library for Scala 3 and ZIO, built incrementally as a learning
exercise. This file records the design decisions and, more importantly, *why* each one
was made — including the ones that are deliberately provisional.

Current state: the pure core and the write side. No read side, no serialization, no
persistent store.

---

## The shape of the thing

```
                pure                                    effectful
   ┌───────────────────────────────┐      ┌──────────────────────────────┐
   │  Decider                      │      │  Entity                      │
   │    initial : State            │◄─────┤    state(id)                 │
   │    decide  : (S, C) => E's    │      │    send(id, command)         │
   │    evolve  : (S, E) => S      │      └──────────────┬───────────────┘
   └───────────────────────────────┘                     │
                                                         ▼
                                          ┌──────────────────────────────┐
                                          │  EventStore                  │
                                          │    read(id)                  │
                                          │    append(id, expected, E's) │
                                          └──────────────────────────────┘
```

All business logic lives in `Decider` and is pure. `Entity` is the only place where
effects and domain meet, and it does nothing but sequence: read, replay, decide, append,
retry. `EventStore` knows nothing about commands, state or rejections.

---

## 1. The core is a decider, and it is pure

An event-sourced aggregate is described by exactly three things
([Decider.scala](modules/core/src/main/scala/io/taig/grimm/Decider.scala)):

| | |
|---|---|
| `initial: State` | what the thing looks like before anything happened |
| `decide: (State, Command) => Either[Rejection, Chunk[Event]]` | given where we are and what was asked, either refuse or return the facts that now hold |
| `evolve: (State, Event) => State` | apply one recorded fact to a state |

The term *decider* comes from Jérémie Chassaing. Everything else in the library —
stores, concurrency, projections, sagas — is plumbing around these three.

**Why pure:** every business rule becomes testable with no store, no IO and no mocks.
`decide` is a function; you call it with a state and a command and look at what comes
back. This is the load-bearing decision of the whole design, and the reason step 1 of
the project contained no ZIO at all.

### `decide` and `evolve` are asymmetric, and that is the point

`decide` is dense with rules — every guard, every rejection. `evolve` has **none**; see
[BankAccount.scala](modules/core/src/test/scala/io/taig/grimm/BankAccount.scala). An
event is something that already happened, so there is nothing left to refuse. If
`evolve` ever needs to reject something, the bug is in `decide`.

This matters practically: `evolve` runs on every replay forever, including over events
written years ago by older code. It must never fail.

### The variance annotations describe the data flow

```scala
final case class Decider[-Command, State, Event, +Rejection]
```

`Command` is contravariant and `Rejection` covariant because they are pure input and
pure output. `State` and `Event` are invariant because each appears on both sides —
`Event` is produced by `decide` and consumed by `evolve`. The architecture is legible
from the type signature.

### Data encoding, not typeclass

`Decider` is a `case class` of functions rather than a `trait` with `given` instances, so
that a decider is a *value*: it can be built, passed around, and eventually transformed.
The planned combinator work (`dimap`, `zip`, embedding one aggregate in another) is only
possible with this encoding; a typeclass cannot be composed at runtime.

The effectful shell makes the opposite choice — `EventStore` is a `trait` with
implementations, because swapping in-memory for Postgres is exactly what subtyping is
for. **The encoding follows the role, not a blanket house rule.**

---

## 2. Failure has three kinds, and only one is an error

A command can fail in three unrelated ways, and ZIO's typed error channel forces a
position on how they relate.

| Kind | Example | Where it lives |
|---|---|---|
| Domain rejection | `InsufficientFunds` | success channel, as `Either` |
| Version conflict | someone wrote first | success channel, retried internally |
| Store malfunction | connection dropped | error channel (`StoreError`) |

```scala
def send(id: StreamId, command: Command): IO[StoreError, Either[Rejection, State]]
```

**Why:** a rejection means the system worked correctly and the answer was no. That is a
successful answer to "may I?", not a malfunction, so it does not belong in an error
channel. A conflict is the same argument — losing a race is a normal thing to happen.
The error channel is reserved for things that are genuinely broken.

**Consequence:** conflicts never reach the caller at all. Retrying is the only sensible
response, so surfacing them would just push the same loop onto every user.

**Cost:** callers unwrap an `Either` inside a `ZIO`. Accepted deliberately; the
alternatives considered were a Scala 3 union type (`IO[StoreError | Conflict | R, S]`,
rejected because `R` is unbounded and the union degenerates) and a single wrapper ADT
(rejected because it wraps domain rejections in library types the domain never asked
for).

---

## 3. State models its own lifecycle

`BankAccount.State` has a `NotOpened` case rather than being wrapped in
`Option[State]`:

```scala
enum State:
  case NotOpened
  case Active(balance: Long)
  case Closed
```

**Why:** absence *is* a domain state, not a missing value. Modelling it in the type
keeps `decide` exhaustive and lets the compiler point out unhandled combinations. An
`Option` would push that check to runtime and lose the distinction between "never
existed" and "closed".

---

## 4. Versions count events

```scala
opaque type Version = Long
val Initial: Version = 0L
```

A stream holding three events is at version `3`; an empty stream is at `0`.

**Why not "index of the last event":** that encoding needs a magic `-1` (or a
`NoStream` case) to represent emptiness, and every arithmetic site becomes an
opportunity for an off-by-one.

**Why `opaque type`:** a version and an account balance are both `Long`, and the
compiler should refuse to confuse them. The representation is erased, so this costs
nothing at runtime.

---

## 5. Streams, not one global log

The log is partitioned by
[`StreamId`](modules/core/src/main/scala/io/taig/grimm/StreamId.scala), so replaying one
bank account never reads another's events.

There is deliberately **no aggregate-type namespacing** in `StreamId`. Every aggregate
type gets its own typed `EventStore[Event]`, so `StreamId("1")` of two different types
already live in different stores.

> ⚠️ This is the decision the read side will challenge. Projections need to consume
> events across many streams in a defined order, and there is currently no global
> ordering whatsoever. Expect this to change.

---

## 6. Optimistic concurrency, in one signature

```scala
def append(id: StreamId, expected: Version, events: Chunk[Event])
    : IO[StoreError, Either[Conflict, Version]]
```

The caller *declares* the version its decision was based on. The store refuses the write
if that assumption has since been invalidated. No locks are taken, and no transaction is
held open while the caller thinks.

Two details in
[EventStore.scala](modules/core/src/main/scala/io/taig/grimm/EventStore.scala) that are
easy to get wrong:

- **The check and the write must be one atomic step.** A `ref.get` followed by a
  `ref.set` would let two fibers observe the same version and both conclude they had
  won — putting a race inside the very mechanism built to detect races. `Ref.modify` is
  a compare-and-swap, so there is no gap.

- **`read` returns the version explicitly**, even though with count-based versions and a
  full read it equals `events.length`. The redundancy is deliberate: the store is the
  authority on version, and the equality stops holding the moment reads become partial
  or start from a snapshot.

### On conflict, re-decide — do not re-append

The most important five lines in the library, in
[Entity.send](modules/core/src/main/scala/io/taig/grimm/Entity.scala):

```
read → replay → decide → append
                            └── on conflict: start again from read
```

The retry restarts from the **read**, which re-runs `decide`. It does *not* re-append the
events already computed.

**Why it must:** those events were justified by a state that no longer exists. Another
writer may have drained the balance since. Blindly re-appending would violate the exact
invariant `decide` exists to protect — and this is invisible until it has corrupted data.

This is why the test for it is *not* "no writes are lost". A blind re-append passes that
one happily while overdrawing the account. The real test is: balance 50, ten concurrent
`Withdraw(10)`, and **exactly five must succeed**.

### Known limitation

Retries are unbounded, so sustained contention could livelock. Bounding it requires a
third kind of failure that is neither a domain rejection nor a store malfunction, and
that conversation is deferred.

---

## 7. Testing decisions

### The load-bearing property

```scala
decider.replay(events) == state
```

The state obtained by replaying a log equals the state obtained by issuing the commands
that produced it
([DeciderSpec](modules/core/src/test/scala/io/taig/grimm/DeciderSpec.scala)). Every layer
added from here — stores, snapshots, projections, sagas — works by replaying, so if this
can be broken, none of them can be trusted.

The generator deliberately emits nonsense commands (negative deposits, closing unopened
accounts) because the property must hold regardless of whether the commands make sense.

### A concurrency test must prove its own premise

Instrumenting the store to count conflicts revealed that 50 concurrent deposits produced
**222 conflicts on the JVM and zero on Scala.js**. The whole read → decide → append chain
is synchronous, so on a single-threaded scheduler the fibers never interleaved: both
concurrency tests were passing on JS without ever exercising the retry path. Green, and
meaningless.

The fix is the `Contended` store wrapper in
[EntitySpec](modules/core/src/test/scala/io/taig/grimm/EntitySpec.scala): it inserts a
`ZIO.yieldNow` between read and append, forcing interleaving on both platforms (190
conflicts on JS), and it counts conflicts so each test can `assertTrue(observed > 0)`.

**The general rule this establishes:** when a test depends on a race happening, make it
assert that the race happened.

The invariants themselves hold under every possible interleaving, so the tests are not
scheduler-dependent or flaky.

### Both platforms are tested on purpose

`core` is `CrossType.Pure` and compiles to JS as well. Running `coreJS/test` is the check
that no JVM-only API leaked into what is meant to be a portable core — and it exercises
the invariants against a genuinely different execution model.

---

## 8. Deliberate omissions

Each of these is a decision to defer, not an oversight.

| Omitted | Why |
|---|---|
| **Serialization** | Storing `Chunk[Event]` directly keeps the write side about concurrency. Codecs arrive with the first real database. |
| **A persistent store** | `core` is `CrossType.Pure` and compiles to JS, so a JDBC store cannot live there. It needs its own JVM-only module. |
| **Snapshots** | An optimisation, and a second source of truth to reason about. Easier to appreciate once naive replay is felt to be slow. |
| **Introspection** | Deriving an aggregate descriptor (every command / event / rejection / state case name) from `Mirror.SumOf` is purely additive. Considered and consciously postponed. |
| **Bounded retries** | Needs a failure category that does not yet exist. See §6. |
| **Global event ordering** | Not needed by the write side; will be forced by the read side. See §5. |

`StoreError` is currently unreachable — nothing in the in-memory store can fail, so its
error channel could honestly be `Nothing`. Worth noticing rather than hiding: failure
handling is entirely untested until a real store exists.

---

## Roadmap

1. ~~Pure core: `Decider`~~ — done
2. ~~Write side: `EventStore`, `Entity`, optimistic concurrency~~ — done
3. **Read side** — projections folding the log into read models, `ZStream`
   subscriptions, catch-up vs live, eventual consistency. Forces the global-ordering
   question in §5.
4. **Combinators** — `dimap`, `zip`, embedding aggregates, event upcasting/versioning;
   law-based property tests.
5. **Snapshots** — stop replaying from event zero; where `History.version` earns its keep.
6. **Processes and sagas** — reacting to events with new commands, at-least-once
   delivery, idempotency.
7. **Introspection** — the `Mirror`-derived descriptor.

---

## Build notes

- Scala 3.8.4, ZIO 2.1.26, sbt 2.0.7.
- JVM + Scala.js cross-project, `CrossType.Pure`. The JVM project is `core`, the JS one
  `coreJS`.
- `zio-test` needs no framework registration: sbt 2's `TestFrameworks.All` (the default
  value of `testFrameworks`) already includes `zio.test.sbt.ZTestFramework`.
- **Use `sbt core/testFull` to run everything.** In sbt 2, `test` is incremental and
  silently skips specs whose inputs have not changed, so its reported counts are
  misleading if you are checking whether the suite really ran.
- Formatting is `sbt scalafmtAll`; `sbt-houserules` supplies the config in memory, so
  there is no `.scalafmt.conf` on disk.
