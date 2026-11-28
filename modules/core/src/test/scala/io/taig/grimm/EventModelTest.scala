package io.taig.grimm

import io.taig.grimm.EventModel.Violation
import io.taig.grimm.Fixture.{*, given}
import zio.test.*

object EventModelTest extends ZIOSpecDefault:
  val library = EventModel("Library")(events, commands = (borrow, move, peek))

  override def spec: Spec[TestEnvironment, Any] = suite("EventModelTest")(
    test("the decision models and projections are reached through the commands, each once, in declaration order"):
      assertTrue(
        library.commands.map(_.name) == List("Borrow", "Move", "Peek"),
        library.decisionModels.map(_.name) == List("Lending", "Restocking", "Peek"),
        library.projections.map(_.name) == List("Shelves", "Loans", "Stock")
      )
    ,
    test("a command is found by its name"):
      assertTrue(library.command("Move").map(_.name) == Some("Move"), library.command("Burn").isEmpty)
    ,
    test("a model whose rules all hold has no violations"):
      assertTrue(library.validate.isEmpty)
    ,
    test("two different decision models can't share a name"):
      // Declares its model inline, which is named after the command and so clashes with the named model `Lending`
      val lending = command("Lending", input = borrowInput)
        .reads(i => (loans = Loans.of(i.member)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(events, commands = (borrow, lending))
      assertTrue(model.validate == List(Violation.DuplicateName("decisionModel:Lending")))
    ,
    test("two different projections can't share a name"):
      val other = projection("Loans", by = Member)(0).on(joined)((count, _) => count + 1)
      val inspect = command("Inspect", input = borrowInput)
        .reads(i => (loans = other.of(i.member)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(events, commands = (borrow, inspect))
      assertTrue(model.validate == List(Violation.DuplicateName("projection:Loans")))
    ,
    test("a projection only consumes event types of the event set"):
      // Reads `Stock`, which consumes `BookMoved`, without emitting it
      val count = command("Count", input = borrowInput)
        .reads(i => (stock = Stock.of(i.shelf)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(Events(shelfBuilt, borrowed, joined), commands = (borrow, count))
      assertTrue(model.validate == List(Violation.UnknownEventType("projection:Stock", "BookMoved")))
  )
