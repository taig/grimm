package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.circe.Json
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.scenario.Result
import zio.test.*

import java.time.Instant
import java.util.UUID

object PureTest extends ZIOSpecDefault:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val front: ShelfId = ShelfId("front")
  val librarian: Author = Author(member = Some(MemberId("librarian")))
  val supplied = (now = Instant.EPOCH, loan = loanId)
  val pure: Pure[Author] = Pure(EventModel("Library")(events, commands = borrow))

  val accepted: Scenario.Command = scenario(borrow, "A member borrows from a shelf with room")
    .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)))
    .when(Borrow(alice, BookId("1"), front), librarian, supplied)
    .thenAccepted(List(borrowed(Borrowed(alice, BookId("1"), Location(front)))), loanId)

  val rejected: Scenario.Command = scenario(borrow, "A full shelf lends nothing")
    .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)), borrowed(Borrowed(bob, BookId("2"), Location(front))))
    .when(Borrow(alice, BookId("1"), front), librarian, supplied)
    .thenRejected(ShelfFull)

  def expecting(scenario: Scenario.Command)(change: Outcome.Accepted => Outcome.Accepted): Scenario.Command =
    scenario.expected match
      case outcome: Outcome.Accepted => scenario.copy(expected = change(outcome))
      case _: Outcome.Rejected       => scenario

  def eachEvent(change: Outcome.Event => Outcome.Event)(outcome: Outcome.Accepted): Outcome.Accepted =
    outcome.copy(events = outcome.events.map(change))

  def failed(result: Result): Boolean = result match
    case _: Result.Failed => true
    case _                => false

  override val spec: Spec[TestEnvironment, Any] = suite("PureTest")(
    test("the library's scenarios pass"):
      val pure = Pure(LibraryScenarios.library)
      assertTrue(LibraryScenarios.all.map(pure.run).forall(_ == Result.Passed))
    ,
    test("a history's erasure event shreds the personal values of the subjects it names, and of no other"):
      val pure = Pure(Greetings.model)
      assertTrue(Greetings.commands.map(pure.run) == List(Result.Passed, Result.Passed))
    ,
    test("a number is read, and an outcome judged, in the form a store keeps it in"):
      val pure = Pure(Meters.model)
      assertTrue(Meters.commands.map(pure.run) == List(Result.Passed, Result.Passed))
    ,
    test("the scenarios of the fixture's constraints pass, their rejections included"):
      val pure = Pure(io.taig.grimm.Lockers.model)
      assertTrue(LockerScenarios.commands.map(pure.run).forall(_ == Result.Passed))
    ,
    test("the scenarios of the fixture's at-least-one constraints pass, their rejections included"):
      val pure = Pure(io.taig.grimm.Staff.model)
      assertTrue(StaffScenarios.commands.map(pure.run).forall(_ == Result.Passed))
    ,
    test("the scenarios of the fixture's decisions that read in steps pass"):
      val pure = Pure(io.taig.grimm.Clubs.model)
      assertTrue(ClubScenarios.commands.map(pure.run).forall(_ == Result.Passed))
    ,
    test("the reaction scenarios of the fixture's automations pass: issued, skipped, dropped, undropped and idle"):
      val pure = Pure(io.taig.grimm.Noticing.model)
      assertTrue(NoticingScenarios.reactions.map(pure.run).forall(_ == Result.Passed))
    ,
    test("the reaction scenarios of the fixture's automations that read in steps pass"):
      val pure = Pure(io.taig.grimm.Announcing.model)
      assertTrue(
        AnnouncingScenarios.reactions.map(pure.run) == AnnouncingScenarios.reactions.map(_ => Result.Passed)
      )
    ,
    test("a reaction compares the events issued, with the metadata the automation issued them with"):
      val pure = Pure(io.taig.grimm.Noticing.model)
      val issued = NoticingScenarios.reactions.head
      val other = issued.copy(expected = issued.expected match
        case Outcome.Issued(request, events) =>
          Outcome.Issued(request, events.map(_.copy(metadata = Json.obj("member" -> Json.fromString("librarian")))))
        case outcome => outcome)
      val skipped = issued.copy(expected = Outcome.Skipped(request = None))
      assertTrue(pure.run(issued) == Result.Passed, failed(pure.run(other)), failed(pure.run(skipped)))
    ,
    test("a reaction scenario names an automation of the event model, an event type triggering it and what it drops"):
      val pure = Pure(io.taig.grimm.Noticing.model)
      val issued = NoticingScenarios.reactions.head
      val dropped = NoticingScenarios.reactions(2)
      assertTrue(
        pure.run(issued.copy(automation = "Burn")) == Result.Invalid("The event model Noticing has no automation Burn"),
        pure.run(
          issued.copy(when = issued.when.copy(event = issued.when.event.copy(eventType = "Joined", version = 1)))
        ) ==
          Result.Invalid("NoticeLoans isn't triggered by Joined"),
        pure.run(dropped.copy(expected = Outcome.Dropped(None, "NoMember", None))) ==
          Result.Invalid("NoticeLoans doesn't drop NoMember"),
        pure.run(dropped.copy(expected = Outcome.Undropped(None, "AlreadyNoticed", None))) ==
          Result.Invalid("NoticeLoans drops AlreadyNoticed, so it never fails on it")
      )
    ,
    test("the reaction scenarios of automations that call a port pass: called, unanswered, issued, skipped, undropped"):
      val pure = Pure(io.taig.grimm.Noticing.bells)
      assertTrue(NoticingScenarios.rings.map(pure.run) == NoticingScenarios.rings.map(_ => Result.Passed))
    ,
    test("a scenario whose automation throws is unreactable, with the class of what it threw"):
      val pure = Pure(io.taig.grimm.Noticing.broken)
      assertTrue(
        pure.run(NoticingScenarios.unreactable) == Result.Unreactable("RingBroken", "java.lang.IllegalStateException")
      )
    ,
    test("a scenario whose automation throws in a later step of its reads is unreactable as well"):
      val pure = Pure(io.taig.grimm.Announcing.broken)
      assertTrue(
        pure.run(AnnouncingScenarios.unreactable) ==
          Result.Unreactable("AnnounceSmudged", "java.lang.IllegalStateException")
      )
    ,
    test("what an automation's command throws escapes as it is, as in a command scenario, blaming no automation"):
      val pure = Pure(io.taig.grimm.Noticing.broken)
      assertTrue(scala.util.Try(pure.run(NoticingScenarios.snapped)) match
        case scala.util.Failure(thrown: IllegalStateException) => thrown.getMessage == "The notice's pen snapped"
        case _                                                 => false)
    ,
    test("a reaction compares the request made of the port as JSON, and shows the one made when it differs"):
      val pure = Pure(io.taig.grimm.Noticing.bells)
      val called = NoticingScenarios.rings.head
      val other = called.copy(expected = Outcome.Called(Json.fromString("2")))
      assertTrue(pure.run(other) == Result.Failed(other.expected, Outcome.Called(Json.fromString("1"))))
    ,
    test("a reaction scenario answers a port only for an automation that calls one, and states its request"):
      val bells = Pure(io.taig.grimm.Noticing.bells)
      val issued = NoticingScenarios.rings(2)
      val answer = Answer(Json.fromString("1"), Json.obj())
      val loans = NoticingScenarios.reactions.head
      assertTrue(
        Pure(io.taig.grimm.Noticing.model).run(loans.copy(when = loans.when.copy(portTable = List(answer)))) ==
          Result.Invalid("NoticeLoans calls no port, so nothing answers it"),
        bells.run(issued.copy(expected = Outcome.Issued(None, Nil))) ==
          Result.Invalid("RingUnnoticed calls Bell before it issues its command"),
        bells.run(NoticingScenarios.rings.head.copy(expected = Outcome.Issued(Some(Json.fromString("1")), Nil))) ==
          Result.Invalid("RingLoans issues no command"),
        bells.run(NoticingScenarios.rings.head.copy(expected = Outcome.Skipped(Some(Json.fromString("1"))))) ==
          Result.Invalid("RingLoans issues no command, so it skips only before it calls its port")
      )
    ,
    test("a port table's response that the port's schema can't read makes the scenario invalid"):
      val issued = NoticingScenarios.rings(2)
      val broken = issued.copy(when = issued.when.copy(portTable = List(Answer(Json.fromString("1"), Json.fromInt(1)))))
      assertTrue(Pure(io.taig.grimm.Noticing.bells).run(broken) match
        case Result.Invalid(reason) => reason.startsWith("Can't decode the response of Bell")
        case _                      => false)
    ,
    test("the scenarios of the fixture's jobs pass, each reaction with a port and without one, and giving up"):
      val pure = Pure(io.taig.grimm.Wishing.model)
      assertTrue(
        WishingScenarios.attempts.map(pure.run) == WishingScenarios.attempts.map(_ => Result.Passed),
        WishingScenarios.givingUp.map(pure.run) == WishingScenarios.givingUp.map(_ => Result.Passed)
      )
    ,
    test("a job's scenario compares the request, the events and their metadata, and shows what differs"):
      val pure = Pure(io.taig.grimm.Wishing.model)
      val ordered = WishingScenarios.orders.head
      val denied = WishingScenarios.givingUp.head
      val unanswered = ordered.copy(portTable = Nil)
      assertTrue(
        pure.run(unanswered) == Result.Failed(ordered.expected, Outcome.Unanswered(Json.fromString("1"))),
        failed(pure.run(denied.copy(expected = Outcome.Issued(None, Nil)))),
        pure.run(denied.copy(expected = Outcome.Idle)) == Result.Failed(Outcome.Idle, denied.expected)
      )
    ,
    test("a job's scenario names a job of the event model, a key of its read model and what the job can reach"):
      val pure = Pure(io.taig.grimm.Wishing.model)
      val ordered = WishingScenarios.orders.head
      val reminded = WishingScenarios.reminders.head
      val denied = WishingScenarios.givingUp.head
      val answer = Answer(Json.fromString("1"), Json.fromInt(7))
      val supplied = ordered.when.supplied
      assertTrue(
        pure.run(ordered.copy(job = "Burn")) == Result.Invalid("The event model Wishing has no job Burn"),
        pure.run(ordered.copy(when = ordered.when.copy(key = List("1", "2")))) ==
          Result.Invalid("The key of the projection Wishes is one value of Wish, not 2"),
        pure.run(ordered.copy(when = ordered.when.copy(supplied = supplied.updated("now", Json.Null)))) ==
          Result.Invalid("Order is supplied no now"),
        pure.run(denied.copy(when = denied.when.copy(supplied = supplied.updated("later", Json.Null)))) ==
          Result.Invalid("Deny is supplied no later"),
        pure.run(ordered.copy(when = ordered.when.copy(at = Instant.MAX))) match
          case Result.Invalid(reason) => reason.startsWith("The date-time")
          case _                      => false
        ,
        pure.run(reminded.copy(portTable = List(answer))) ==
          Result.Invalid("RemindMembers calls no port, so nothing answers it"),
        pure.run(ordered.copy(expected = Outcome.Called(Json.fromString("1")))) ==
          Result.Invalid("OrderBooks issues Order after it calls its port"),
        pure.run(ordered.copy(expected = Outcome.Issued(None, Nil))) ==
          Result.Invalid("OrderBooks calls Supplier before it issues its command"),
        pure.run(reminded.copy(expected = Outcome.Unanswered(Json.fromString("1")))) ==
          Result.Invalid("RemindMembers calls no port, so it makes no request"),
        pure.run(denied.copy(expected = Outcome.Skipped(None))) ==
          Result.Invalid("OrderBooks gives a row up with Deny, so it never skips it"),
        pure.run(denied.copy(expected = Outcome.Unanswered(Json.fromString("1")))) ==
          Result.Invalid("OrderBooks gives a row up without calling a port")
      )
    ,
    test("a scenario whose job throws is unreactable, and what its command throws escapes as it is"):
      val pure = Pure(io.taig.grimm.Wishing.broken)
      assertTrue(
        pure.run(WishingScenarios.unreactable) == Result.Unreactable("OrderBroken", "java.lang.IllegalStateException"),
        scala.util.Try(pure.run(WishingScenarios.snapped)) match
          case scala.util.Failure(thrown: IllegalStateException) => thrown.getMessage == "The denial's pen snapped"
          case _                                                 => false
      )
    ,
    test("a constraint's rejection resolves only for a model that registers the constraint"):
      // The library registers no constraint, so the expected rejection names none of its command's
      val unregistered =
        io.taig.grimm.EventModel("Lockers")(io.taig.grimm.Lockers.events, commands = io.taig.grimm.Lockers.take)
      val rejected = LockerScenarios.commands(1)
      assertTrue(
        Pure(unregistered).run(rejected) == Result.Invalid("Take has no rejection LockerOccupied"),
        Pure(io.taig.grimm.Lockers.model).run(rejected) == Result.Passed
      )
    ,
    test("an accepted command passes when it emits exactly the expected events and replies as expected"):
      assertTrue(pure.run(accepted) == Result.Passed)
    ,
    test("a rejected command passes when it is rejected with the expected rejection"):
      assertTrue(pure.run(rejected) == Result.Passed)
    ,
    test("a rejection with data compares the data"):
      val busy = scenario(borrow, "A member with two loans can't borrow a third")
        .givenEvents(
          shelfBuilt(ShelfBuilt(front, capacity = 9)),
          borrowed(Borrowed(alice, BookId("1"), Location(front))),
          borrowed(Borrowed(alice, BookId("2"), Location(front)))
        )
        .when(Borrow(alice, BookId("3"), front), librarian, supplied)
      assertTrue(
        pure.run(busy.thenRejected(TooManyLoans(2))) == Result.Passed,
        pure.run(busy.thenRejected(TooManyLoans(3))) == Result.Failed(
          expected = Outcome.Rejected("TooManyLoans", Some(Json.fromInt(3))),
          actual = Outcome.Rejected("TooManyLoans", Some(Json.fromInt(2)))
        )
      )
    ,
    test("a different outcome fails, reporting the expected and the actual outcome"):
      val wrong = accepted.copy(expected = Outcome.Rejected("ShelfFull", data = None))
      assertTrue(pure.run(wrong) == Result.Failed(expected = wrong.expected, actual = accepted.expected))
    ,
    test("the reply is compared"):
      val other = expecting(accepted)(_.copy(reply = Json.fromString(UUID(0, 1).toString)))
      assertTrue(pure.run(other) == Result.Failed(expected = other.expected, actual = accepted.expected))
    ,
    test("emitted events are compared exactly: data, derived tags, metadata, and the number of events"):
      val changes: List[Outcome.Accepted => Outcome.Accepted] = List(
        eachEvent(_.copy(data = Json.obj())),
        eachEvent(_.copy(tags = List("Member:alice"))),
        eachEvent(_.copy(metadata = Json.obj("member" -> Json.Null))),
        outcome => outcome.copy(events = outcome.events ++ outcome.events),
        outcome => outcome.copy(events = Nil)
      )
      val results = changes.map(change => pure.run(expecting(accepted)(change)))
      assertTrue(results.forall(failed))
    ,
    test("emitted events are compared in order"):
      val wide = io.taig.grimm
        .command[Borrow]("BorrowTwo")
        .emits(borrowed)
        .decide: (input, _, _, _) =>
          Right(
            io.taig.grimm.Accept(
              List(
                borrowed(Borrowed(input.member, BookId("1"), Location(input.shelf))),
                borrowed(Borrowed(input.member, BookId("2"), Location(input.shelf)))
              ),
              ()
            )
          )
        .schemas(input = borrowInput)
      val pure = Pure(EventModel("Library")(events, commands = wide))
      val inOrder = scenario(wide, "In order")
        .when(Borrow(alice, BookId("1"), front), librarian)
        .thenAccepted(
          List(
            borrowed(Borrowed(alice, BookId("1"), Location(front))),
            borrowed(Borrowed(alice, BookId("2"), Location(front)))
          )
        )
      val reversed = expecting(inOrder)(outcome => outcome.copy(events = outcome.events.reverse))
      assertTrue(pure.run(inOrder) == Result.Passed, failed(pure.run(reversed)))
    ,
    test("event ids and times recorded don't matter"):
      val moved = rejected.copy(history =
        rejected.history.map(_.copy(id = UUID(7, 7), recorded = Instant.parse("2030-01-01T00:00:00Z")))
      )
      assertTrue(pure.run(moved) == Result.Passed)
    ,
    test("a scenario that doesn't decode against the event model is invalid"):
      val unknown = rejected.copy(history = rejected.history.map(_.copy(eventType = "Burned")))
      val version = rejected.copy(history = rejected.history.map(_.copy(version = 4)))
      val joined = expecting(accepted)(eachEvent(_.copy(eventType = "Joined")))
      assertTrue(
        pure.run(unknown) == Result.Invalid("Unknown event type Burned"),
        pure.run(version) == Result.Invalid("ShelfBuilt has no version 4, only 1 to 3"),
        pure.run(joined) == Result.Invalid("Borrow doesn't emit Joined")
      )
    ,
    test("a decode scenario compares the current data its stored data decodes to"):
      val pure = Pure(LibraryScenarios.library)
      val shelf = scenario(shelfBuilt, "A version 1 shelf")
        .givenStored(
          version = 1,
          Json.obj("shelf" -> Json.fromString("front"), "rows" -> Json.fromInt(2), "perRow" -> Json.fromInt(3)),
          librarian
        )
      val actual = Outcome.Decoded(Json.obj("shelf" -> Json.fromString("front"), "capacity" -> Json.fromInt(6)))
      val unreadable = scenario(shelfBuilt, "A version 1 shelf without rows")
        .givenStored(version = 1, Json.obj("shelf" -> Json.fromString("front")), librarian)
        .thenDecodes(ShelfBuilt(front, capacity = 0))
      assertTrue(
        pure.run(shelf.thenDecodes(ShelfBuilt(front, capacity = 6))) == Result.Passed,
        pure.run(shelf.thenDecodes(ShelfBuilt(front, capacity = 5))) == Result.Failed(
          expected = Outcome.Decoded(Json.obj("shelf" -> Json.fromString("front"), "capacity" -> Json.fromInt(5))),
          actual = actual
        ),
        pure.run(unreadable) match
          case Result.Invalid(reason) => reason.startsWith("Can't decode the ShelfBuilt")
          case _                      => false
      )
    ,
    test("a scenario of a command the event model doesn't hold is invalid"):
      val peeking = scenario(peek, "Peeking").when(Borrow(alice, BookId("1"), front), librarian).thenAccepted(Nil)
      assertTrue(pure.run(peeking) == Result.Invalid("The event model Library has no command Peek"))
    ,
    test("an invalid event model fails the run before any scenario is decided"):
      // Reads `Stock`, which consumes `BookMoved`, an event type the event set doesn't contain
      val count = io.taig.grimm
        .command[Borrow]("Count")
        .reads(input => (stock = Stock.of(input.shelf)))
        .decide((_, _, _, _) => Right(io.taig.grimm.Accept(Nil, ())))
      val invalid = Pure(EventModel("Library")(Events(shelfBuilt, borrowed, returned), commands = (borrow, count)))
      assertTrue(
        invalid.run(accepted) == Result.InvalidModel(
          NonEmptyList.of(EventModel.Violation.UnknownEventType("projection:Stock", "BookMoved"))
        )
      )
  )
