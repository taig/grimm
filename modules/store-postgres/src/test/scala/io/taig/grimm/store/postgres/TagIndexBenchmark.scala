package io.taig.grimm.store.postgres

import cats.data.NonEmptyList
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Tag
import io.taig.grimm.scenario.Conformance.event
import io.taig.grimm.scenario.Conformance.item
import io.taig.grimm.scenario.Conformance.query
import io.taig.grimm.store.AppendCondition
import skunk.AppliedFragment
import skunk.Void
import skunk.codec.all.text
import skunk.implicits.*
import zio.*
import zio.interop.catz.*
import zio.test.*

/** The `text[]` tag index with a GIN, `fastupdate = off`, at store size: what a decision's read, a read of two tags, a
  * read of a tag many events carry, and a conditional append take. It prints what it measured, which
  * `docs/benchmarks/tag-index.md` records, and fails if Postgres plans Grimm's own read, or the condition of an append
  * that read from the start, without the index, or the condition of one that read up to the head without the primary
  * key. It asserts no timings, which a shared machine can't keep.
  */
object TagIndexBenchmark extends ZIOSpecDefault:
  /** How many events the store holds. */
  val events: Int = 1_000_000

  /** How many members the events concern, ten events each. */
  val members: Int = 100_000

  /** How many shelves the events concern, a thousand events each. A member's ten events are on ten shelves in a row, so
    * a member's tag and a shelf's together select at most one event.
    */
  val shelves: Int = 1_000

  /** The event types, all of which every query names. */
  val types: List[String] = List("Joined", "Borrowed", "Returned", "Moved", "Renamed")

  /** How many times each statement runs, after as many runs to warm the caches up. */
  val samples: Int = 50

  /** The tag of the `index`th member. */
  def member(index: Int): Tag = Tag("Member", s"m$index")

  /** The tag of the `index`th shelf. */
  def shelf(index: Int): Tag = Tag("Shelf", s"s$index")

  /** The events of any type that carry all of `tags`. */
  def carrying(tags: Tag*): Query = query(item(types*)(tags*))

  /** Fills `config`'s schema with the store's events, in one statement, through the index as appends write it. The
    * event `number` is the member `number % members`'s, on the shelf `(number % members + number / members) % shelves`.
    */
  def fill(config: PostgresConfig): Task[Unit] =
    PostgresBackendTest.execute(config):
      s"""INSERT INTO ${PostgresBackend.quote(config.schema)}.event
            (id, type, version, tags, data, metadata, recorded)
          SELECT gen_random_uuid(), (ARRAY[${types
          .map(name => s"'$name'")
          .mkString(", ")}])[number % ${types.size} + 1], 1,
            ARRAY['Member:m' || (number % $members), 'Shelf:s' || ((number % $members + number / $members) % $shelves)],
            '{}', '{}', now()
          FROM generate_series(0, ${events - 1}) number"""

  /** What `statement` takes, `samples` times after as many warm-up runs, each run given a number of its own. */
  def measure(statement: Int => Task[Any]): Task[Measured] =
    ZIO.foreachDiscard(0 until samples)(statement) *>
      ZIO
        .foreach(samples until 2 * samples)(number => statement(number).timed.map(_._1))
        .map(timings => Measured(timings.toList.sorted))

  /** Timings in order, shortest first. */
  final case class Measured(timings: List[Duration]):
    /** The timing that half of the others are shorter than. */
    val median: Duration = timings(timings.size / 2)

    /** The timing that 95 percent of the others are shorter than. */
    val p95: Duration = timings((timings.size * 95) / 100)

    /** Both, in microseconds. */
    val describe: String = s"median ${median.toNanos / 1000} µs, p95 ${p95.toNanos / 1000} µs"

  /** The plan Postgres picks for `statement` with its arguments, as `EXPLAIN` prints it. */
  def plan(config: PostgresConfig, statement: AppliedFragment): Task[String] =
    val explained = sql"EXPLAIN ".apply(Void) |+| statement
    PostgresBackend
      .pool[Task](config, 1)
      .use(_.use(_.execute(explained.fragment.query(text))(explained.argument)))
      .map(_.mkString("\n"))

  override val spec: Spec[TestEnvironment, Any] = suite("TagIndexBenchmark")(
    test("reads by tag and append conditions go through an index at a million events, the GIN unless near the head"):
      for
        config <- TestPostgres.fresh
        table = s"${PostgresBackend.quote(config.schema)}.event"
        (filling, _) <- PostgresBackend.factory[Task](config).backend.use_.zipRight(fill(config)).timed
        _ <- PostgresBackendTest.execute(config)(s"ANALYZE $table")
        results <- PostgresBackend
          .factory[Task](config)
          .backend
          .use: backend =>
            def read(query: Query) = backend.head.flatMap(backend.read(query, Position.start, _).compile.toList)
            for
              decision <- measure(number => read(carrying(member(number * 7919 % members))))
              both <- measure(number => read(carrying(member(number * 7919 % members), shelf(number * 7919 % shelves))))
              hot <- measure(number => read(carrying(shelf(number % shelves))))
              // Each against the head it read, on a member of its own, so none conflicts
              appending <- measure: number =>
                val tag = member(members + number)
                backend.head.flatMap: head =>
                  backend.appending(
                    _.insert(
                      NonEmptyList.one(event(number.toLong, "Joined", tag)),
                      Some(AppendCondition(carrying(tag), head))
                    )
                  )
              sizes <- ZIO.foreach(List(carrying(member(1)), carrying(member(1), shelf(1)), carrying(shelf(1))))(
                read(_).map(_.size)
              )
              head <- backend.head
            yield (decision, both, hot, appending, sizes, head)
        (decision, both, hot, appending, sizes, head) = results
        reads <- ZIO.foreach(List(carrying(member(1)), carrying(member(1), shelf(1)))): query =>
          plan(config, PostgresBackend.reading(table, query, Position.start, head, Some(config.batchSize)))
        // A condition after the head it read scans the few positions past it by the primary key, one from the start
        // searches the tags
        conditions <- ZIO.foreach(List(head, Position.start)): after =>
          plan(config, PostgresBackend.conflicting(table, AppendCondition(carrying(member(1)), after)))
        report = List(
          s"Filling $events events took ${filling.toMillis} ms",
          s"A decision's read of one member's ${sizes.head} events: ${decision.describe}",
          s"A read of one member on one shelf, ${sizes(1)} event: ${both.describe}",
          s"A read of one shelf's ${sizes(2)} events: ${hot.describe}",
          s"A conditional append of one event: ${appending.describe}"
        )
        _ <- Live.live(Console.printLine(report.mkString("Tag index at store size\n  ", "\n  ", "")))
      yield assertTrue(
        sizes == List(events / members, 1, events / shelves),
        reads.forall(_.contains("event_tags")),
        conditions.head.contains("event_pkey"),
        conditions(1).contains("event_tags"),
        !(reads ++ conditions).exists(_.contains("Seq Scan"))
      )
  ) @@ TestAspect.tag("postgres") @@ TestAspect.withLiveClock @@ TestAspect.timeout(10.minutes)
