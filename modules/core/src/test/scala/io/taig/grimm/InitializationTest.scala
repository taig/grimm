package io.taig.grimm

import io.taig.otter.component.JsonComponent
import zio.test.*

/** An object that holds a projection, the read model's object over it, and the event model of both: whichever of the
  * two objects is touched first initializes the other one. An object is initialized once, so every case has its own.
  */
object InitializationTest extends ZIOSpecDefault:
  import Fixture.{*, given}
  import JsonComponent.int

  object ReadModelFirst:
    val Giving = projection("Giving", by = global)(0).on(donated)((count, _) => count + 1)

    object Given extends ReadModel(Giving, int, version = 1, Inline):
      val exactly = lookup(state => Equal(state, int)).single
      val most = lookup(state => Descending(state, int)).paged

    val model = EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = Given)

    /** The event set lacks the event type that the read model's projection consumes. */
    val lacking =
      EventModel("Library")(Events(borrowed), constraints = EmptyTuple, commands = borrow, readModels = (Given, Loaned))

    object Loaned extends ReadModel(Loans, int, version = 1, Inline)

  object EventModelFirst:
    val Giving = projection("Giving", by = global)(0).on(donated)((count, _) => count + 1)

    object Given extends ReadModel(Giving, int, version = 1, Inline):
      val exactly = lookup(state => Equal(state, int)).single
      val most = lookup(state => Descending(state, int)).paged

    val model = EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = Given)

  /** What `model` knows of its read models: their names, their lookups, and the projections they are kept up to date
    * by.
    */
  def known(model: EventModel[?, ?, ?, ?, ?, ?, ?]): (List[String], List[String], Boolean) =
    val names = model.readModels.map(_.name: String)
    (names, model.readModels.flatMap(_.lookups.map(_.name)), model.projections.exists(_.name == "Giving"))

  override val spec: Spec[TestEnvironment, Any] = suite("InitializationTest")(
    test("an event model knows a read model that was touched first, and that needed the object holding both"):
      val touched = ReadModelFirst.Given
      val violations = ReadModelFirst.lacking.validate
      assertTrue(
        touched.lookups.map(_.name) == List("exactly", "most"),
        known(ReadModelFirst.model) == (List("Giving"), List("exactly", "most"), true),
        ReadModelFirst.model.readModels == List(touched),
        ReadModelFirst.model.validate.isEmpty,
        violations.contains(EventModel.Violation.UnknownEventType("projection:Giving", "Donated"))
      )
    ,
    test("an event model that was touched first knows a read model of the object holding both"):
      val touched = EventModelFirst.model
      assertTrue(
        known(touched) == (List("Giving"), List("exactly", "most"), true),
        touched.readModels == List(EventModelFirst.Given),
        touched.validate.isEmpty
      )
  )
