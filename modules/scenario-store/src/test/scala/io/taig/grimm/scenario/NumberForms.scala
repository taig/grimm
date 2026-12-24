package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.circe.syntax.*
import io.taig.grimm.Accept
import io.taig.grimm.Async
import io.taig.grimm.Contains
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Metadata
import io.taig.grimm.NormalForm
import io.taig.grimm.NormalFormTest
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.StorableTest
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Store
import io.taig.grimm.subject
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID
import scala.util.Random

/** A number comes back in one form from every store, however it was written, wherever a fold that tells its forms apart
  * reads it: in an event, its metadata and a row, from an append, a catch-up and a rebuild (ADR 0040).
  */
object NumberForms:
  /** What was measured of an `item`: a `secret` amount of its `owner` among it. */
  final case class Measured(
      item: String,
      double: Double,
      decimal: BigDecimal,
      doubles: List[Double],
      owner: String,
      secret: Personal[String, BigDecimal]
  )

  /** An item's last measurement, and what each fold of one printed of the event and of the row it found. */
  final case class Measurement(
      double: Double,
      decimal: BigDecimal,
      doubles: List[Double],
      secret: BigDecimal,
      printed: List[String]
  )

  /** Tells apart what is equal as a number: zero from negative zero, and decimals by their scale. */
  def print(double: Double, decimals: BigDecimal*): String = (1 / double +: decimals).mkString(" ")

  given Metadata[BigDecimal] = metadata(bigDecimal)

  val Item = tagType("Item", string)

  val Owner = subject("Owner", string)

  val measured = event("Measured")(
    (field("item", string) :*
      field("double", double) :*
      field("decimal", bigDecimal) :*
      field("doubles", collection.list(double)) :*
      field("owner", string) :*
      field("secret", personal(Owner, bigDecimal))).to[Measured]
  ).tags(event => (Item.of(event.item), Owner.of(event.owner)))

  val state: Json.Record[Measurement] =
    (field("double", double) :*
      field("decimal", bigDecimal) :*
      field("doubles", collection.list(double)) :*
      field("secret", bigDecimal) :*
      field("printed", collection.list(string))).to[Measurement]

  val initial: Measurement = Measurement(1, 1, Nil, 1, Nil)

  def fold(state: Measurement, data: Measured, metadata: BigDecimal): Measurement =
    val secret = data.secret.revealed.getOrElse(BigDecimal(1))
    val printed = List(print(data.double, data.decimal, secret, metadata), print(state.double, state.decimal))
    Measurement(data.double, data.decimal, data.doubles, secret, state.printed ++ printed)

  val Appended = projection("Appended", by = Item)(initial)
    .on(measured)((state, event) => fold(state, event.data, event.metadata))

  val AppendedMeasurements = readModel(Appended, state, version = 1, Inline)
    .lookup("byDouble")(state => Equal(state.double, double))
    .list
    .lookup("byDecimal")(state => Equal(state.decimal, bigDecimal))
    .list
    .lookup("byDoubles")(state => Equal(state.doubles, collection.list(double)))
    .list
    .lookup("holding")(state => Contains(state.doubles, double))
    .list

  val CaughtUp = projection("CaughtUp", by = Item)(initial)
    .on(measured)((state, event) => fold(state, event.data, event.metadata))

  val CaughtUpMeasurements = readModel(CaughtUp, state, version = 1, Async)

  val measure = command("Measure", input = measured.schema)
    .emits(measured)
    .decide((input, _, _, _) => Right(Accept(List(measured(input)), ())))

  /** Answers with what the folds of an item printed, and prints what a decision reads. */
  val recall = command("Recall", input = string, reply = collection.list(string))
    .reads(item => (appended = Appended.of(item)))
    .decide: (_, state, _, _) =>
      Right(Accept(Nil, state.appended.printed :+ print(state.appended.double, state.appended.decimal)))

  val model = EventModel("NumberForms")(
    Events(measured),
    constraints = EmptyTuple,
    commands = (measure, recall),
    readModels = (AppendedMeasurements, CaughtUpMeasurements)
  )

  def measurement(item: String, double: Double, decimal: String): Measured =
    Measured(item, double, BigDecimal(decimal), List(double), "ada", Revealed("ada", BigDecimal(decimal)))

  /** An event as a scenario holds it, whose numbers are written as `double` and `decimal`. */
  def stored(id: Long, item: String, double: String, decimal: String): Store.Stored = Store.Stored(
    "Measured",
    version = 1,
    io.circe.Json.obj(
      "item" -> item.asJson,
      "double" -> StorableTest.number(double),
      "decimal" -> StorableTest.number(decimal),
      "doubles" -> io.circe.Json.arr(StorableTest.number(double)),
      "owner" -> "ada".asJson,
      "secret" -> io.circe.Json
        .obj(
          Personal.Field -> io.circe.Json.obj("subject" -> "Owner:ada".asJson, "value" -> StorableTest.number(decimal))
        )
    ),
    StorableTest.number(decimal),
    UUID(0, id),
    Instant.EPOCH
  )

  /** Numbers as they are written, each with the form a store keeps it in: those known, and any others, which Postgres
    * writes itself.
    */
  val forms: List[(String, String)] =
    val random = Random(1)
    def digits(size: Int) = List.fill(size)(random.nextInt(10)).mkString
    def any(texts: String*) = texts(random.nextInt(texts.size))
    val others = List.fill(200):
      val integer = any("0", s"${1 + random.nextInt(9)}${digits(random.nextInt(25))}")
      val fraction = any("", s".${digits(1 + random.nextInt(25))}", s".${"0" * (1 + random.nextInt(5))}")
      val exponent = any("", s"${any("e", "E")}${any("", "+", "-")}${random.nextInt(60)}")
      s"${any("", "-")}$integer$fraction$exponent"
    NormalFormTest.forms ++ others.map(text => text -> NormalForm(StorableTest.number(text)).noSpaces)

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    suite("A number comes back in one form")(
      test("from an append, a read, a decision, a fold as it is appended, a catch-up and a rebuild"):
        Conformance.deployed(database, model): (store, backend, commits) =>
          val items = List("a", "b")
          for
            accepted <- store.execute(measure)(measurement("a", -0.0, "1E+2"), BigDecimal("0.00"))
            _ <- store.seed(BigDecimal("0.00"))(measured(measurement("a", -0.0, "1E+2")))
            _ <- store.seed(List(stored(1, "b", "-0.0", "1E+2"), stored(2, "b", "-0.0", "1E+2")))
            _ <- store.settle
            head <- backend.head
            read <- backend.read(Query.All, Position.start, head).compile.toList
            recalled <- ZIO.foreach(items)(store.execute(recall)(_, BigDecimal(1)))
            appended <- ZIO.foreach(items)(store.get(AppendedMeasurements, _))
            caughtUp <- ZIO.foreach(items)(store.get(CaughtUpMeasurements, _))
            _ <- ZIO.foreachDiscard(Store.readModels(model))(commits.rebuild(_, NonEmptyList.of(List("a"), List("b"))))
            rebuilt <- ZIO.foreach(items)(store.get(AppendedMeasurements, _))
          yield
            val envelopes = accepted.toOption.toList.flatMap(_.events)
            val rows = List("Infinity 100", "Infinity 100")
            assertTrue(
              // A personal value prints without what it holds, which the rows print
              envelopes.map(event => s"${event.data} ${event.metadata}") ==
                List("Measured(a,0.0,100,List(0.0),ada,Revealed(ada, ***)) 0"),
              read.map(event => event.data.hcursor.downField("double").focus.map(_.noSpaces)) ==
                List.fill(4)(Some("0.0")),
              read.map(event => event.data.hcursor.downField("decimal").focus.map(_.noSpaces)) ==
                List.fill(4)(Some("100")),
              read.map(_.metadata.noSpaces) == List("0.00", "0.00", "100", "100"),
              appended.map(_.printed) == List(
                List("Infinity 100 100 0", "1.0 1", "Infinity 100 100 0", "Infinity 100"),
                List("Infinity 100 100 100", "1.0 1", "Infinity 100 100 100", "Infinity 100")
              ),
              appended.map(row => print(row.double, row.decimal)) == rows,
              appended.map(row => print(row.doubles.head, row.secret)) == rows,
              recalled.map(_.map(_.reply)) == appended.map(row => Right(row.printed :+ "Infinity 100")),
              caughtUp.map(_.toString) == appended.map(_.toString),
              rebuilt.map(_.toString) == appended.map(_.toString)
            )
      ,
      test("whatever it was written as"):
        Conformance.deployed(database, model): (store, backend, _) =>
          val items = forms.indices.toList.map(_.toString)
          for
            _ <- store.seed(forms.zipWithIndex.map { case ((written, _), index) =>
              stored(index.toLong, index.toString, "1", written)
            })
            _ <- store.settle
            head <- backend.head
            read <- backend.read(Query.All, Position.start, head).compile.toList
            appended <- ZIO.foreach(items)(store.get(AppendedMeasurements, _))
            caughtUp <- ZIO.foreach(items)(store.get(CaughtUpMeasurements, _))
          yield
            /** The numbers, as they were written, that `texts` doesn't hold in the forms `expected`. They are named
              * instead of compared, since the diff of two texts of many thousand digits doesn't fit into memory.
              */
            def differing(texts: List[String], expected: List[String]): List[String] =
              forms.map(_._1).zip(texts.zipAll(expected, "", "")).collect {
                case (written, (text, form)) if text != form => written
              }
            val kept = forms.map(_._2)
            // circe reads every zero as one without decimal places
            val decimals = kept.map(BigDecimal(_)).map(decimal => if decimal.signum == 0 then "0" else decimal.toString)
            val texts = read.flatMap(_.data.hcursor.downField("decimal").focus.map(_.noSpaces))
            val differ = List(
              "read" -> differing(texts, kept),
              "metadata" -> differing(read.map(_.metadata.noSpaces), kept),
              "appended" -> differing(appended.map(_.decimal.toString), decimals),
              "secret" -> differing(appended.map(_.secret.toString), decimals),
              "caught up" -> differing(caughtUp.map(_.toString), appended.map(_.toString))
            )
            assertTrue(differ.filter(_._2.nonEmpty) == Nil)
      ,
      test("so a lookup finds it by any of its forms"):
        Conformance.deployed(database, model): (store, _, _) =>
          for
            _ <- store.seed(BigDecimal(1))(
              measured(measurement("a", -0.0, "1E+2")),
              measured(measurement("b", 0.0, "100.00"))
            )
            byDouble <- ZIO.foreach(List(0.0, -0.0))(store.lookup(AppendedMeasurements.byDouble)(_))
            byDecimal <- ZIO.foreach(List("1E+2", "100", "100.0"))(decimal =>
              store.lookup(AppendedMeasurements.byDecimal)(BigDecimal(decimal))
            )
            byDoubles <- ZIO.foreach(List(0.0, -0.0))(double =>
              store.lookup(AppendedMeasurements.byDoubles)(List(double))
            )
            holding <- ZIO.foreach(List(0.0, -0.0))(store.lookup(AppendedMeasurements.holding)(_))
          yield assertTrue(
            byDouble.map(_.map(_.key)) == List.fill(2)(List("a", "b")),
            byDecimal.map(_.map(_.key)) == List.fill(3)(List("a", "b")),
            byDoubles.map(_.map(_.key)) == List.fill(2)(List("a", "b")),
            holding.map(_.map(_.key)) == List.fill(2)(List("a", "b"))
          )
      ,
      test("in a scenario, whichever runner runs it"):
        val runner = StoreRunner(model, Conformance.store(database, model))
        val meters = StoreRunner(Meters.model, Conformance.store(database, Meters.model))
        // In the order of their texts, 11 comes before 1E+2, but after 100
        val events = List(measurement("a", -0.0, "1E+2"), measurement("b", -0.0, "11"))
        def row(decimal: String) = Measurement(
          -0.0,
          BigDecimal(decimal),
          List(-0.0),
          BigDecimal(decimal),
          List(s"Infinity ${BigDecimal(decimal).toBigInt} ${BigDecimal(decimal).toBigInt} 1", "1.0 1")
        )
        val reads = List(
          scenario(AppendedMeasurements, "A row is fetched as its state is written")
            .givenEvents(BigDecimal(1))(events.map(measured(_))*)
            .thenFetched("a", row("1E+2")),
          scenario(AppendedMeasurements, "Rows are found as their states are written")
            .givenEvents(BigDecimal(1))(events.map(measured(_))*)
            .thenFound(AppendedMeasurements.byDouble)(-0.0, List(row("1E+2"), row("11")))
        )
        for
          commands <- ZIO.foreach(Meters.commands)(meters.run)
          found <- ZIO.foreach(reads)(runner.run)
        yield assertTrue(commands == List.fill(2)(Result.Passed), found == List.fill(2)(Result.Passed))
    )
