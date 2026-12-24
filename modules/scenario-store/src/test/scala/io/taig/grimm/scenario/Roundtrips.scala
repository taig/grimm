package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect
import cats.syntax.all.*
import io.circe.syntax.*
import io.taig.grimm.Accept
import io.taig.grimm.Async
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Metadata
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.Query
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

  /** Who recorded an event, never nobody, which only reading it checks. */
  given Metadata[String] = metadata(string(std.text.required))

  val Sensor = tagType("Sensor", string)

  val Owner = subject("Owner", string)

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

  val Measuring = projection("Measuring", by = Sensor)(0).on(measured)((count, _) => count + 1)

  /** Delivered asynchronously, so that no append folds a measurement. */
  val Measurements = readModel(Measuring, int, version = 1, Async)

  val Installing = projection("Installing", by = Sensor)(Installation(Instant.EPOCH))
    .on(installed)((_, event) => Installation(event.recorded))

  val Installations =
    readModel(Installing, field("recorded", now.schema).toRecord.to[Installation], version = 1, Inline)

  /** Takes a measurement, reading the ones there are of its sensor. */
  val measure = command("Measure", input = measured.schema)
    .reads(input => (measuring = Measuring.of(input.sensor)))
    .emits(measured)
    .decide((input, _, _, _) => Right(Accept(List(measured(input)), ())))

  val install = command("Install", input = installed.schema)
    .emits(installed)
    .decide((input, _, _, _) => Right(Accept(List(installed(input)), ())))

  val model = EventModel("Roundtrips")(
    Events(measured, installed),
    constraints = EmptyTuple,
    commands = (measure, install),
    readModels = (Measurements, Installations)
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
    )
