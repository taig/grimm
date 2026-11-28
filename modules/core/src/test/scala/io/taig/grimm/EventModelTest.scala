package io.taig.grimm

import io.taig.grimm.EventModel.Violation
import io.taig.grimm.Fixture.{*, given}
import io.taig.otter.component.JsonComponent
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
    test("decision models are reached through nesting too, each once, before the projections they read"):
      val lending = EventModel("Library")(events, commands = exchange)
      assertTrue(
        lending.decisionModels.map(_.name) == List("Exchanging", "Lending"),
        lending.projections.map(_.name) == List("Shelves", "Loans"),
        lending.validate.isEmpty
      )
    ,
    test("two different decision models reached only through nesting can't share a name"):
      val first = decisionModel("Inner", (member = Member)).reads(p => (loans = Loans.of(p.member)))
      val second = decisionModel("Inner", (shelf = Shelf)).reads(p => (shelf = Shelves.of(p.shelf)))
      val left = command("Left", input = borrowInput)
        .reads(decisionModel("Left", (member = Member)).reads(p => (inner = first((member = p.member)))))(i =>
          (member = i.member)
        )
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val right = command("Right", input = borrowInput)
        .reads(decisionModel("Right", (shelf = Shelf)).reads(p => (inner = second((shelf = p.shelf)))))(i =>
          (shelf = i.shelf)
        )
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(events, commands = (left, right))
      assertTrue(model.validate == List(Violation.DuplicateName("decisionModel:Inner")))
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
    test("an upcaster that reads the envelope reads the event set's metadata"):
      val foreign =
        given Metadata[String] = metadata(JsonComponent.string)
        event("Shelved", version = 2)(location).upcastFrom(1, location)((v1, recorded) =>
          v1.copy(ShelfId(recorded.metadata))
        )
      val plain =
        given Metadata[String] = metadata(JsonComponent.string)
        event("Placed", version = 2)(location).upcastFrom(1, location)(v1 => v1)
      val model = EventModel("Library")(events ++ Events((foreign, plain)), commands = borrow)
      assertTrue(model.validate == List(Violation.ForeignMetadata("eventType:Shelved")))
    ,
    test("a projection only consumes event types of the event set"):
      // Reads `Stock`, which consumes `BookMoved`, without emitting it
      val count = command("Count", input = borrowInput)
        .reads(i => (stock = Stock.of(i.shelf)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(Events(shelfBuilt, borrowed, joined, returned), commands = (borrow, count))
      assertTrue(model.validate == List(Violation.UnknownEventType("projection:Stock", "BookMoved")))
    ,
    test("a constraint's claims and releases select through tag selectors their event types declare"):
      import Lockers.*
      // Tags only the locker, so the member's path selects no tag
      val rented = event("LockerRented")(taking)
        .tags(e => Locker.of(e.locker))
      val renting = unique("Renting", value = Locker, holder = Member)
        .claimedBy(rented)(value = _.locker, holder = _.member)
        .claimedBy(lockerTaken)(value = _.locker, holder = _.member)
        .rejects("Rented")
      val model = EventModel("Lockers")(Events(lockerTaken, rented), constraints = renting, commands = take)
      assertTrue(
        Lockers.model.validate.isEmpty,
        model.validate == List(Violation.UndeclaredTag("constraint:Renting", "LockerRented", "Member", List("member")))
      )
    ,
    test("a bare value is claimed only through an event type that declares its bare tag type"):
      import Staff.*
      // Concerns a librarian, but doesn't carry the tag that says so
      val appointed = event("LibrarianAppointed")(hiring).tags(e => Member.of(e.member))
      val appointing = atLeastOne("Appointed", value = Librarian, holder = Member)
        .claimedBy(appointed)(holder = _.member)
        .claimedBy(librarianHired)(holder = _.member)
        .releasedBy(librarianDismissed)(holder = _.member)
        .rejects("LastAppointed")
      val model = EventModel("Staff")(Events(librarianHired, librarianDismissed, appointed), appointing, dismiss)
      assertTrue(
        Staff.model.validate.isEmpty,
        model.validate == List(Violation.UndeclaredTag("constraint:Appointed", "LibrarianAppointed", "Librarian", Nil))
      )
    ,
    test("an at-least-one constraint guards the commands that emit its releases, not its claims"):
      import Staff.*
      assertTrue(
        Staff.model.guarding(hire).isEmpty,
        Staff.model.guarding(dismiss) == List(Librarians),
        Staff.model.guarding(resign) == List(Librarians, Curators),
        Staff.model.rejections(remove).map(_.name) == List("LastCurator")
      )
    ,
    test("a constraint only claims and releases through event types of the event set"):
      import Lockers.*
      val model = EventModel("Lockers")(Events(lockerTaken, lockerFreed), constraints = Occupancy, commands = take)
      assertTrue(
        model.validate == List(
          Violation.UnknownEventType("constraint:Occupancy", "LockerHandedOver"),
          Violation.UnknownEventType("constraint:Occupancy", "MemberLeft")
        )
      )
    ,
    test("a constraint whose holders a decision model reads is registered"):
      import Lockers.*
      val model = EventModel("Lockers")(events, constraints = Labels, commands = label)
      val reading = EventModel("Lockers")(events, constraints = Labels, commands = (label, claim))
      assertTrue(
        model.validate.isEmpty,
        reading.validate == List(Violation.UnregisteredConstraint("constraint:Occupancy"))
      )
    ,
    test("the constraints that guard a command add their rejections to its own, and no two share a name"):
      import Lockers.*
      val clashing = command("Clash", input = taking)
        .emits(lockerTaken)
        .rejects(rejection("LockerOccupied"))
        .decide((input, _, _, _) => Right(Accept(List(lockerTaken(LockerTaken(input.locker, input.member))), ())))
      val model = EventModel("Lockers")(events, constraints = (Occupancy, Labels), commands = clashing)
      assertTrue(
        Lockers.model.guarding(take) == List(Occupancy),
        Lockers.model.guarding(leave).isEmpty,
        Lockers.model.rejections(label).map(_.name) == List("LabelTaken"),
        model.validate == List(Violation.DuplicateName("command:Clash/rejection:LockerOccupied"))
      )
  )
