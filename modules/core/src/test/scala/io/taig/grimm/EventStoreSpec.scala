package io.taig.grimm

import io.taig.grimm.BankAccount.Event
import zio.Chunk
import zio.test.*

object EventStoreSpec extends ZIOSpecDefault:
  val id: StreamId = StreamId("account-1")

  override def spec = suite("EventStore.inMemory")(
    test("a stream that was never written reads as empty at the initial version"):
      for
        store <- EventStore.inMemory[Event]
        events <- store.read(id)
      yield assertTrue(events.isEmpty, Version.of(events) == Version.Initial)
    ,
    test("appending at the expected version advances it by the number of events"):
      for
        store <- EventStore.inMemory[Event]
        appended <- store.append(id, Version.Initial, Chunk(Event.Opened, Event.Deposited(100)))
        events <- store.read(id)
      yield assertTrue(
        appended == Right(Version.of(events)),
        Version.of(events).value == 2L,
        events == Chunk(Event.Opened, Event.Deposited(100))
      )
    ,
    test("appending at a version the stream has moved past is refused, and writes nothing"):
      for
        store <- EventStore.inMemory[Event]
        _ <- store.append(id, Version.Initial, Chunk(Event.Opened))
        stale <- store.append(id, Version.Initial, Chunk(Event.Deposited(100)))
        events <- store.read(id)
      yield assertTrue(
        stale == Left(Conflict(expected = Version.Initial, actual = Version.of(Chunk(Event.Opened)))),
        events == Chunk(Event.Opened)
      )
    ,
    test("streams are independent: a write to one does not move the other"):
      for
        store <- EventStore.inMemory[Event]
        _ <- store.append(id, Version.Initial, Chunk(Event.Opened))
        other <- store.read(StreamId("account-2"))
      yield assertTrue(Version.of(other) == Version.Initial)
    ,
    test("readAll returns every stream interleaved in the order events were committed"):
      for
        store <- EventStore.inMemory[Event]
        _ <- store.append(id, Version.Initial, Chunk(Event.Opened))
        _ <- store.append(StreamId("account-2"), Version.Initial, Chunk(Event.Opened))
        _ <- store.append(id, Version.of(Chunk(Event.Opened)), Chunk(Event.Deposited(100)))
        log <- store.readAll(Position.Initial)
      yield assertTrue(
        log.map(_.stream) == Chunk(id, StreamId("account-2"), id),
        log.map(_.event) == Chunk(Event.Opened, Event.Opened, Event.Deposited(100))
      )
    ,
    test("positions count the whole log, not the stream: they are global and gapless"):
      for
        store <- EventStore.inMemory[Event]
        _ <- store.append(id, Version.Initial, Chunk(Event.Opened, Event.Deposited(1)))
        _ <- store.append(StreamId("account-2"), Version.Initial, Chunk(Event.Opened))
        log <- store.readAll(Position.Initial)
      yield assertTrue(log.map(_.position.value) == Chunk(1L, 2L, 3L))
    ,
    test("readAll from a position returns only what came after it, which is how a projection resumes"):
      for
        store <- EventStore.inMemory[Event]
        _ <- store.append(id, Version.Initial, Chunk(Event.Opened, Event.Deposited(1)))
        consumed <- store.readAll(Position.Initial).map(_.last.position)
        _ <- store.append(id, Version.of(Chunk(Event.Opened, Event.Deposited(1))), Chunk(Event.Withdrawn(1)))
        rest <- store.readAll(consumed)
      yield assertTrue(rest.map(_.event) == Chunk(Event.Withdrawn(1)))
  )
