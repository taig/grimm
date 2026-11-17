package io.taig.grimm

import zio.{Chunk, Ref, Task, UIO}

/** Somebody else appended to this stream between our read and our write.
  *
  * Not a failure: an expected outcome under concurrency, and the reason `Entity` retries.
  */
final case class Conflict(expected: Version, actual: Version)

/** An append-only log, partitioned into streams.
  *
  * Nothing here can overwrite anything: events are facts, and facts do not change. Everything a system needs -- current
  * state, read models, audit trails -- is derived by folding.
  *
  * The two reads exist because the write side and the read side want the log sliced differently. `read` follows the
  * consistency boundary: one aggregate, in isolation, which is all a command needs to see. `readAll` follows time: the
  * whole store in append order, which is the only thing a projection can resume from.
  *
  * The error channel is `Throwable` and holds only genuine malfunctions: the network went away, the disk is full. A
  * rejected command and a lost race are both the system working correctly, so neither appears there.
  *
  * @tparam Event
  *   invariant: reads produce events, append consumes them.
  */
trait EventStore[Event]:
  /** Every event in one stream. Its version is `Version.of` the result, so the store need not report it. */
  def read(id: StreamId): Task[Chunk[Event]]

  /** Every event appended after `from`, across all streams, in the order they were committed. */
  def readAll(from: Position): Task[Chunk[Committed[Event]]]

  /** Append `events` to `id`, but only if the stream is still at `expected`.
    *
    * Returns the new version, or the `Conflict` describing the race that was lost. A conflict is reported in the
    * success channel because it is a legitimate answer to the question that was asked.
    */
  def append(id: StreamId, expected: Version, events: Chunk[Event]): Task[Either[Conflict, Version]]

object EventStore:
  def inMemory[Event]: UIO[EventStore[Event]] = Ref.make(Chunk.empty[Committed[Event]]).map(new InMemory(_))

  /** One ordered log, with per-stream reads as a filter over it -- which is what a database table with an
    * auto-incrementing key and an index on the stream column already is. Keeping a `Map` of streams instead would be
    * faster to read and unable to answer the read side at all, because a map has no order.
    *
    * Note the error channel: nothing in here can fail, so every method could honestly be typed `UIO`. That is worth
    * noticing rather than glossing over -- it means the tests never exercise the failure paths a real store will have.
    */
  final private class InMemory[Event](log: Ref[Chunk[Committed[Event]]]) extends EventStore[Event]:
    override def read(id: StreamId): Task[Chunk[Event]] = log.get.map(events(_, id))

    override def readAll(from: Position): Task[Chunk[Committed[Event]]] = log.get.map(_.drop(from.value.toInt))

    override def append(id: StreamId, expected: Version, events: Chunk[Event]): Task[Either[Conflict, Version]] =
      // `Ref.modify` is a single atomic compare-and-set. Reading the version and then writing in two steps would put a
      // race inside the very mechanism meant to detect races.
      log.modify: log =>
        val current = this.events(log, id)
        val version = Version.of(current)

        if version != expected then (Left(Conflict(expected, version)), log)
        else
          val committed = events.zipWithIndex.map: (event, index) =>
            Committed(Position.of(log.length + index + 1L), id, event)

          (Right(Version.of(current ++ events)), log ++ committed)

    private def events(log: Chunk[Committed[Event]], id: StreamId): Chunk[Event] =
      log.collect { case committed if committed.stream == id => committed.event }
