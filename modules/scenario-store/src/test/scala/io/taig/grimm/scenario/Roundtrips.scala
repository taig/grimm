package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect
import cats.syntax.all.*
import io.circe.syntax.*
import io.taig.grimm.Accept
import io.taig.grimm.Async
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.ForeignEvent
import io.taig.grimm.Inline
import io.taig.grimm.Metadata
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.now
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Store
import io.taig.grimm.subject
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.JsonCirce
import io.taig.otter.component.JsonComponent.*
import io.taig.validation.std
import zio.Exit
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.lang.reflect.Proxy
import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** An event comes back from every store as it was appended (ADR 0038): one that its own schemas wouldn't read again is
  * refused, and the time it was recorded is the same whenever it is read.
  */
object Roundtrips:
  /** A measurement of a `sensor`, whose `limit` is a personal value of its `owner`. */
  final case class Measured(
      sensor: String,
      value: Double,
      unit: String,
      owner: String,
      limit: Personal[String, Double]
  )

  final case class Installed(sensor: String)

  final case class Installation(recorded: Instant)

  /** A `sensor` is given a `name`, which may be empty, and a `place`, which may be too. */
  final case class Named(sensor: String, name: String, place: String)

  final case class Name(name: String)

  /** Who recorded an event, never nobody, which only reading it checks. */
  given Metadata[String] = metadata(string(std.text.required))

  val Sensor = tagType("Sensor", string)

  val Owner = subject("Owner", string)

  /** Never empty, which only reading it checks, while an event writes it as any text. */
  val Place = tagType("Place", string(std.text.required))

  /** Writes any text, and reads only units, saying which text isn't one. */
  val unit: Json.Primitive.Text[String] =
    codec("unit", unit => Either.cond(Set("K", "C").contains(unit), unit, s"$unit isn't a unit"), identity)

  val measured = event("Measured")(
    (field("sensor", string) :*
      field("value", double) :*
      field("unit", unit) :*
      field("owner", string) :*
      field("limit", personal(Owner, double))).to[Measured]
  ).tags(event => (Sensor.of(event.sensor), Owner.of(event.owner)))

  val installed = event("Installed")(field("sensor", string).toRecord.to[Installed])
    .tags(event => Sensor.of(event.sensor))

  /** Another event type of the name of `installed`, which the event set doesn't hold. It leaves out the tag. */
  val untagged = event("Installed")(installed.schema)

  val named = event("Named")(
    (field("sensor", string) :* field("name", string) :* field("place", string)).to[Named]
  ).tags(event => (Sensor.of(event.sensor), Place.of(event.place)))

  /** Renamed for the read model that is delivered asynchronously. */
  val renamed = event("Renamed")(named.schema).tags(event => Sensor.of(event.sensor))

  val Measuring = projection("Measuring", by = Sensor)(0).on(measured)((count, _) => count + 1)

  /** Delivered asynchronously, so that no append folds a measurement. */
  val Measurements = readModel(Measuring, int, version = 1, Async)

  val Installing = projection("Installing", by = Sensor)(Installation(Instant.EPOCH))
    .on(installed)((_, event) => Installation(event.recorded))

  val Installations =
    readModel(Installing, field("recorded", now.schema).toRecord.to[Installation], version = 1, Inline)

  /** A name that is never empty, which only reading a row checks. */
  val name: Json.Record[Name] = field("name", string(std.text.required)).toRecord.to[Name]

  val Naming = projection("Naming", by = Sensor)(Name("unnamed")).on(named)((_, event) => Name(event.data.name))

  val Names = readModel(Naming, name, version = 1, Inline)

  val Renaming = projection("Renaming", by = Sensor)(Name("unnamed")).on(renamed)((_, event) => Name(event.data.name))

  val Renames = readModel(Renaming, name, version = 1, Async)

  /** The last name given at a place, delivered asynchronously, so that no append reads the place as a key. */
  val Placing = projection("Placing", by = Place)("").on(named)((_, event) => event.data.name)

  val Places = readModel(Placing, string, version = 1, Async)

  val rename = command("Name", input = named.schema)
    .emits(named)
    .decide((input, _, _, _) => Right(Accept(List(named(input)), ())))

  /** Takes a measurement, reading the ones there are of its sensor. */
  val measure = command("Measure", input = measured.schema)
    .reads(input => (measuring = Measuring.of(input.sensor)))
    .emits(measured)
    .decide((input, _, _, _) => Right(Accept(List(measured(input)), ())))

  val install = command("Install", input = installed.schema)
    .emits(installed)
    .decide((input, _, _, _) => Right(Accept(List(installed(input)), ())))

  /** Lists the event type of the event set, and returns an event of the other one of its name. */
  val misplace = command("Misplace", input = installed.schema)
    .emits(installed)
    .decide((input, _, _, _) => Right(Accept(List(untagged(input)), ())))

  val model = EventModel("Roundtrips")(
    Events(measured, installed, named, renamed),
    constraints = EmptyTuple,
    commands = (measure, install, misplace, rename),
    readModels = (Measurements, Installations, Names, Renames, Places)
  )

  val plain: Measured = Measured("a", 1.5, "K", "ada", Revealed("ada", 2.5))

  /** ZIO's `Async`, but its clock stands at `time`, to the nanosecond, as a `Clock` may tell it. ZIO's own tells
    * microseconds.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def standing(time: Instant): effect.Async[Task] =
    val async = effect.Async[Task]
    val sinceEpoch = time.getEpochSecond.seconds + time.getNano.nanos
    Proxy
      .newProxyInstance(
        getClass.getClassLoader,
        Array(classOf[effect.Async[Task]]),
        (_, method, arguments) =>
          if method.getName == "realTime" then ZIO.succeed(sinceEpoch)
          else method.invoke(async, Option(arguments).toList.flatten*)
      )
      .asInstanceOf[effect.Async[Task]]

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    suite("An event comes back as it was appended")(
      test("an event that its own schemas wouldn't read again is refused, and nothing is appended"):
        Conformance.deployed(database, model): (store, backend, _) =>
          def refused(reason: String) = Exit.fail(Defect.Unreadable("Measured", reason))
          val infinite = List(Double.PositiveInfinity, Double.NegativeInfinity, Double.NaN)
          val numbers = infinite.flatMap: number =>
            List(plain.copy(value = number), plain.copy(limit = Revealed("ada", number)))
          // Named by what its schema asks for, never by what its parser says, which quotes the text
          val events = numbers.map(_ -> refused("its data breaks *.type double")) :+
            plain.copy(unit = "furlong") -> refused("its data breaks *.type unit")
          for
            seeded <- ZIO.foreach(events)((event, _) => store.seed("ada")(measured(event)).exit)
            // One event of a batch refuses all of it
            batch <- store.seed("ada")(measured(plain), measured(plain.copy(unit = "furlong"))).exit
            emitted <- ZIO.foreach(events)((event, _) => store.execute(measure)(event, "ada").exit)
            anonymous <- store.seed("")(measured(plain)).exit
            head <- backend.head
          yield assertTrue(
            seeded == events.map(_._2),
            batch == refused("its data breaks *.type unit"),
            emitted == events.map(_._2),
            anonymous == refused("its metadata breaks primitive.text.minimum > 0 code points"),
            head == Position.start
          )
      ,
      test("an event of another event type than the event set's one of its name is refused, and nothing is appended"):
        Conformance.deployed(database, model): (store, backend, _) =>
          val refused = Exit.fail(ForeignEvent("Installed"))
          for
            seeded <- store.seed("ada")(installed(Installed("a")), untagged(Installed("b"))).exit
            executed <- store.execute(misplace)(Installed("a"), "ada").exit
            head <- backend.head
          yield assertTrue(
            model.validate.isEmpty,
            seeded == refused,
            executed == refused,
            head == Position.start
          )
      ,
      test("an event is refused if the tag type of one of its tags wouldn't read it again"):
        Conformance.deployed(database, model): (store, backend, _) =>
          val nowhere = Named("a", "one", place = "")
          val refused =
            Exit.fail(Defect.Unreadable("Named", "its tag Place breaks primitive.text.minimum > 0 code points"))
          val scenarios =
            Store.Stored(
              "Named",
              version = 1,
              JsonCirce.encoder(named.schema)(nowhere),
              "ada".asJson,
              UUID(0, 1),
              Instant.EPOCH
            )
          for
            seeded <- store.seed("ada")(named(nowhere)).exit
            emitted <- store.execute(rename)(nowhere, "ada").exit
            invalid <- store.seed(List(scenarios))
            head <- backend.head
            _ <- store.seed("ada")(named(nowhere.copy(place = "attic")))
            _ <- store.settle
            name <- store.get(Places, "attic")
          yield assertTrue(seeded == refused, emitted == refused, invalid.isLeft, head == Position.start, name == "one")
      ,
      test("a row that its own schema wouldn't read again is refused, and stays as it was"):
        Conformance.deployed(database, model): (store, backend, commits) =>
          def refused(id: ReadModel.Id, position: Position) = Exit.fail(
            Defect.Unfoldable(
              id,
              position,
              "The row wouldn't be read again: it breaks primitive.text.minimum > 0 code points"
            )()
          )
          val renames = Store.readModels(model).filter(_.id == Renames.id)
          val one = Named("a", "one", "attic")
          for
            _ <- store.seed("ada")(named(one), renamed(one))
            _ <- store.settle
            before <- backend.head
            appended <- store.seed("ada")(named(one.copy(name = ""))).exit
            command <- store.execute(rename)(one.copy(name = ""), "ada").exit
            after <- backend.head
            _ <- store.seed("ada")(renamed(one.copy(name = "")))
            // The empty name is refused although the next event of the same batch gives the row another one
            _ <- store.seed("ada")(renamed(one.copy(name = "two")))
            async <- store.settle.exit
            rebuilt <- ZIO.foreach(renames)(commits.rebuild(_, NonEmptyList.one(List("a"))).exit)
            kept <- store.get(Names, "a")
            stale <- store.get(Renames, "a")
            // The key can still be written
            _ <- store.seed("ada")(named(one.copy(name = "two")))
            next <- store.get(Names, "a")
          yield
            val position = (exit: Exit[Throwable, Any]) =>
              exit.causeOption.flatMap(_.failureOption).collect { case defect: Defect.Unfoldable => defect.position }
            assertTrue(
              position(appended).exists(position => appended == refused(Names.id, position)),
              position(command).exists(position => command == refused(Names.id, position)),
              after == before,
              position(async).exists(position => async == refused(Renames.id, position)),
              rebuilt == List(async),
              kept == Name("one"),
              stale == Name("one"),
              next == Name("two")
            )
      ,
      test("the time an event was recorded is the same when it is appended, read and folded again"):
        /** The times every event was recorded, as the append answers them, as they are read, and as an inline read
          * model holds them after the append and after a rebuild, on a store whose clock stands at `time`.
          */
        def recorded(time: Instant): Task[List[List[Instant]]] = database.flatMap: factory =>
          val sensors = List("a", "b")
          val installations = Store.readModels(model).filter(_.id == Installations.id)
          // As a scenario holds it, recorded at whatever time it names
          val scenarios = Store.Stored(
            "Installed",
            version = 1,
            io.circe.Json.obj("sensor" -> "b".asJson),
            "ada".asJson,
            UUID(0, 1),
            time
          )
          val store = Store[Task](using standing(time))(model, factory)
          (store, Conformance.committing(factory, Store.readModels(model))).tupled.use:
            case (store, (backend, commits)) =>
              def rows = ZIO.foreach(sensors)(store.get(Installations, _)).map(_.map(_.recorded))
              for
                accepted <- store.execute(install)(Installed("a"), "ada")
                _ <- store.seed(List(scenarios))
                head <- backend.head
                read <- backend.read(Query.All, Position.start, head).map(_.recorded).compile.toList
                appended <- rows
                _ <- ZIO.foreachDiscard(installations)(commits.rebuild(_, NonEmptyList.of(List("a"), List("b"))))
                rebuilt <- rows
              yield List(accepted.toOption.toList.flatMap(_.events).map(_.recorded), read, appended, rebuilt)

        // The second one is rounded up to the next second by Postgres, if it is handed the nanoseconds
        for
          early <- recorded(Instant.parse("2024-01-01T10:00:00.123456789Z"))
          late <- recorded(Instant.parse("2024-01-01T10:00:00.999999999Z"))
        yield assertTrue(
          early.map(_.distinct) == List.fill(4)(List(Instant.parse("2024-01-01T10:00:00.123456Z"))),
          late.map(_.distinct) == List.fill(4)(List(Instant.parse("2024-01-01T10:00:00.999999Z")))
        )
      ,
      test("a time that no store holds is refused, and the first and the last one that every store does are kept"):
        Conformance.deployed(database, model): (store, backend, _) =>
          val (first, last) = (Instant.parse("0001-01-01T00:00:00Z"), Instant.parse("9999-12-31T23:59:59.999999Z"))
          val outside = List(first.minusNanos(1), last.plusNanos(1000), Instant.MIN, Instant.MAX)
          // Only a scenario names a time like these: a clock doesn't tell them, and an import refuses the future
          def seeding(times: Instant*) = store.seed(
            times.toList.zipWithIndex.map: (time, index) =>
              Store.Stored(
                "Installed",
                version = 1,
                io.circe.Json.obj("sensor" -> index.toString.asJson),
                "ada".asJson,
                UUID(0, index.toLong),
                time
              )
          )
          for
            refused <- ZIO.foreach(outside)(seeding(_).exit)
            head <- backend.head
            _ <- seeding(last, first)
            kept <- ZIO.foreach(List("0", "1"))(store.get(Installations, _)).map(_.map(_.recorded))
          yield assertTrue(
            refused.forall(
              _ == Exit.fail(Defect.Unstorable("Installed", "a time before the year 1 or after the year 9999"))
            ),
            head == Position.start,
            kept == List(last, first)
          )
    )
