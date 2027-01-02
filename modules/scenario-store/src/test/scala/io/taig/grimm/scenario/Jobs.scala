package io.taig.grimm.scenario

import io.taig.grimm.Emitted
import io.taig.grimm.Event
import io.taig.grimm.Fixture.Joined
import io.taig.grimm.Fixture.joined
import io.taig.grimm.Job
import io.taig.grimm.Noticing.automaton
import io.taig.grimm.Position
import io.taig.grimm.Reaction
import io.taig.grimm.Wishing.*
import io.taig.grimm.scenario.Conformance.*
import io.taig.grimm.scenario.WishingScenarios.*
import io.taig.grimm.store.Store
import zio.Cause
import zio.Exit
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.util.UUID

/** The part of the conformance suite about jobs: the fixture's attempts and what it gives up on a store, and what a
  * store derives the ids of their commands from.
  */
object Jobs:
  def apply(database: Database): Spec[Any, Throwable] =
    val runner = StoreRunner(model, store(database, model))
    val snapping = StoreRunner(broken, store(database, broken))

    /** The id of the event that what `react` does with the row of `wish` is accepted with, as `at` leaves the row, on a
      * fresh store that holds `history`, as if one before had been lost after its command was issued.
      */
    def minted(wish: WishId, history: List[History])(
        react: (Store[Task, model.type], Job.Taken[WishId, Standing]) => Task[Reaction[Any, List[Event[Any, ?]]]]
    ): Task[Option[UUID]] =
      store(database, model).use: store =>
        for
          _ <- store.seed(automaton)(history*)
          rows <- store.due(orderBooks, at = noon, limit = None)
          reactions <- ZIO.foreach(rows.filter(_.row.key == wish))(react(store, _))
        yield reactions.flatMap(idOf).headOption

    def attempted(
        wish: WishId,
        at: Job.Taken[WishId, Standing] => Job.Taken[WishId, Standing] = identity
    )(history: History*): Task[Option[UUID]] = minted(wish, history.toList): (store, taken) =>
      store.attempt(orderBooks, at(taken), Map(Supplier.name -> (_ => ZIO.succeed(7))), supplied = None)

    def givenUp(at: Job.Taken[WishId, Standing] => Job.Taken[WishId, Standing] = identity)(
        history: History*
    ): Task[Option[UUID]] =
      minted(wish, history.toList)((store, taken) => store.giveUp(orderBooks, at(taken), supplied = None))

    suite("Jobs")(
      suite("The fixture's attempts on a store, its port answered from the port table")(
        WishingScenarios.attempts.map(scenario =>
          test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
        )*
      ),
      suite("What the fixture's jobs give up on a store")(
        WishingScenarios.givingUp.map(scenario =>
          test(scenario.title)(runner.run(scenario).map(result => assertTrue(result == Result.Passed)))
        )*
      ),
      test("a scenario whose job throws is unreactable on a store, by the class of what it threw"):
        snapping
          .run(WishingScenarios.unreactable)
          .map(result => assertTrue(result == Result.Unreactable("OrderBroken", "java.lang.IllegalStateException")))
      ,
      test("what a job's command throws fails the run as it is on a store, as in a command scenario"):
        snapping
          .run(WishingScenarios.snapped)
          .exit
          .map(exit =>
            assertTrue(exit match
              case Exit.Failure(Cause.Fail(thrown: IllegalStateException, _)) =>
                thrown.getMessage == "The denial's pen snapped"
              case _ => false)
          )
      ,
      test(
        "an attempt made again mints the same ids, which another row, a row that changed and the last command don't"
      ):
        for
          first <- attempted(wish)(alone*)
          again <- attempted(wish)((alone :+ wishing(WishId("2"), alice, "2"))*)
          neighbor <- attempted(WishId("2"))(joined(Joined(alice)), wishing(WishId("2"), alice, "1"))
          changed <- attempted(wish)((alone :+ wishing(wish, alice, "3"))*)
          last <- givenUp()(alone*)
          lastAgain <- givenUp()(alone*)
        yield assertTrue(
          first.isDefined,
          again == first,
          lastAgain == last,
          List(first, neighbor, changed, last).flatten.distinct.size == 4
        )
      ,
      test("the ids of a job's commands follow from its name, the command, the row's key and the row's last event"):
        // Worked out apart from the store, for a row whose last event is at position 7
        val at = (taken: Job.Taken[WishId, Standing]) => taken.copy(position = Position(7))
        for
          first <- attempted(wish, at)(alone*)
          last <- givenUp(at)(alone*)
        yield assertTrue(
          first == Some(UUID.fromString("5afea0c9-1f49-88e5-bb82-fa57100f8c55")),
          last == Some(UUID.fromString("11b9ad53-6273-8806-8277-676986a2b7c2"))
        )
    )

  private type History = Emitted["Joined" | "Wished" | "Ordered" | "Denied" | "Reminded"]

  /** Alice, whose only wish is the one the tests take. */
  private val alone: List[History] = List(joined(Joined(alice)), wishing(wish, alice, "1"))

  /** The id that the only event of `reaction` holds, if its command was accepted with one. */
  // The store decoded the event's data through the schema of its type
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def idOf(reaction: Reaction[Any, List[Event[Any, ?]]]): Option[UUID] = reaction match
    case Reaction.Issued(_, List(event)) if event.eventType == "Ordered" => Some(event.data.asInstanceOf[Ordered].id)
    case Reaction.Issued(_, List(event)) if event.eventType == "Denied"  => Some(event.data.asInstanceOf[Denied].id)
    case _                                                               => None
