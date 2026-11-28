package io.taig.grimm.store.memory

import cats.data.NonEmptyList
import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.command
import io.taig.grimm.scenario.LibraryScenarios
import io.taig.grimm.scenario.Result
import io.taig.grimm.scenario.StoreRunner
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
  )
