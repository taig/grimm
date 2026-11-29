package io.taig.grimm.store.memory

import cats.data.NonEmptyList
import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.command
import io.circe.Json
import io.taig.grimm.scenario.LibraryScenarios
import io.taig.grimm.scenario.Outcome
import io.taig.grimm.scenario.Result
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.StoreRunner
import io.taig.grimm.scenario.Visitors
import io.taig.grimm.store.Store
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

object StoreRunnerTest extends ZIOSpecDefault:
  import LibraryScenarios.library

  override def spec: Spec[TestEnvironment, Any] = suite("StoreRunnerTest")(
    test("every scenario runs on a fresh store"):
      val runner = StoreRunner(library, Store.memory[Task](library))
      // Takes the shelf's only place, so a second run on the same store would find it full
      val scenario = LibraryScenarios.commands.head
      for results <- ZIO.foreach(List(scenario, scenario))(runner.run)
      yield assertTrue(results == List(Result.Passed, Result.Passed))
    ,
    test("an invalid event model fails the run before any scenario is run"):
      // Reads `Stock`, which consumes `BookMoved`, an event type the event set doesn't contain
      val count = command("Count", input = borrowInput)
        .reads(i => (stock = Stock.of(i.shelf)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val invalid = EventModel("Library")(Events(shelfBuilt, borrowed, returned), commands = (borrow, count))
      val runner = StoreRunner(invalid, Store.memory[Task](invalid))
      for result <- runner.run(LibraryScenarios.commands.head)
      yield assertTrue(
        result == Result.InvalidModel(
          NonEmptyList.of(EventModel.Violation.UnknownEventType("projection:Stock", "BookMoved"))
        )
      )
    ,
    test("a scenario of a command the event model doesn't hold is invalid"):
      val small = EventModel("Library")(events, commands = borrow)
      val runner = StoreRunner(small, Store.memory[Task](small))
      for result <- runner.run(LibraryScenarios.commands.filter(_.command == "Peek").head)
      yield assertTrue(result == Result.Invalid("The event model Library has no command Peek"))
    ,
    test("a read scenario of a lookup the read model doesn't declare, or with an argument it doesn't read, is invalid"):
      val runner = StoreRunner(Visitors.model, Store.memory[Task](Visitors.model))
      def found(lookup: String, arguments: Json*) =
        Scenario.Read("Visiting", "Nobody", history = Nil, Outcome.Found(lookup, arguments.toList, states = Nil))
      for
        unknown <- runner.run(found("nearby", Json.fromString("front")))
        missing <- runner.run(found("byLoans"))
        undecodable <- runner.run(found("byLoans", Json.fromString("many")))
        valid <- runner.run(found("byLoans", Json.fromInt(1)))
      yield assertTrue(
        unknown == Result.Invalid("The read model Visiting has no lookup nearby"),
        missing == Result.Invalid("The lookup byLoans takes 1 arguments, not 0"),
        undecodable match
          case Result.Invalid(reason) => reason.startsWith("Can't decode the argument of byLoans")
          case _                      => false
        ,
        valid == Result.Passed
      )
  )
