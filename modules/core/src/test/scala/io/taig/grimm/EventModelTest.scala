package io.taig.grimm

import io.taig.grimm.EventModel.Violation
import io.taig.grimm.Fixture.{*, given}
import io.taig.otter.component.JsonComponent
import io.taig.otter.component.JsonComponent.to
import io.taig.validation.std
import zio.test.*

import scala.concurrent.duration.*

object EventModelTest extends ZIOSpecDefault:
  final case class Signed(shelf: ShelfId, by: Personal[MemberId, String])
  final case class Placed(shelf: ShelfId)
  final case class Vouched(member: MemberId, note: Personal[MemberId, Personal[MemberId, String]])
  final case class Departed(member: MemberId, shelf: ShelfId)

  final case class Renamed(member: MemberId, name: Personal[MemberId, String])
  final case class Naming(
      shelves: Set[ShelfId],
      aliases: Set[Personal[MemberId, String]],
      latest: Option[Personal[MemberId, String]]
  )
  final case class Nesting(shelf: ShelfId, few: Option[ShelfId], many: Set[ShelfId])

  val library = EventModel("Library")(events, commands = (borrow, move, peek))

  /** Another tag type of the name of `Shelf`, which reads fewer texts. */
  val Occupied = tagType("Shelf", JsonComponent.string(std.text.required).to[ShelfId])

  val placed = event("Placed")(JsonComponent.field("shelf", shelfId).toRecord.to[Placed])
    .tags(event => Shelf.of(event.shelf))

  override val spec: Spec[TestEnvironment, Any] = suite("EventModelTest")(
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
      val first = decisionModel("Inner", (member = Member)).reads(parameters => (loans = Loans.of(parameters.member)))
      val second = decisionModel("Inner", (shelf = Shelf)).reads(parameters => (shelf = Shelves.of(parameters.shelf)))
      val left = command[Borrow]("Left")
        .reads(
          decisionModel("Left", (member = Member)).reads(parameters => (inner = first((member = parameters.member))))
        )(input => (member = input.member))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val right = command[Borrow]("Right")
        .reads(
          decisionModel("Right", (shelf = Shelf)).reads(parameters => (inner = second((shelf = parameters.shelf))))
        )(input => (shelf = input.shelf))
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
      val lending = command[Borrow]("Lending")
        .reads(input => (loans = Loans.of(input.member)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(events, commands = (borrow, lending))
      assertTrue(model.validate == List(Violation.DuplicateName("decisionModel:Lending")))
    ,
    test("two different projections can't share a name"):
      val other = projection("Loans", by = Member)(0).on(joined)((count, _) => count + 1)
      val inspect = command[Borrow]("Inspect")
        .reads(input => (loans = other.of(input.member)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(events, commands = (borrow, inspect))
      assertTrue(model.validate == List(Violation.DuplicateName("projection:Loans")))
    ,
    test("an upcaster that reads the envelope reads the event set's metadata"):
      val foreign =
        given Metadata[String] = metadata(JsonComponent.string)
        event("Shelved", version = 2)(location).upcastFrom(1, location)((version1, recorded) =>
          version1.copy(ShelfId(recorded.metadata))
        )
      val plain =
        given Metadata[String] = metadata(JsonComponent.string)
        event("Placed", version = 2)(location).upcastFrom(1, location)(version1 => version1)
      val model = EventModel("Library")(events ++ Events((foreign, plain)), commands = borrow)
      assertTrue(model.validate == List(Violation.ForeignMetadata("eventType:Shelved")))
    ,
    test("an event type carries the subject of every personal value it holds as a tag, in every version"):
      import JsonComponent.*
      // Holds the member's name, but is tagged only by the shelf
      val untagged = event("Signed")((field("shelf", shelfId) :* field("by", personal(Member, string))).to[Signed])
        .tags(event => Shelf.of(event.shelf))
      // Held the member's name in its first version only
      val older = event("Placed", version = 2)(field("shelf", shelfId).toRecord.to[Placed])
        .tags(event => Shelf.of(event.shelf))
        .upcastFrom(1, introduction)(version1 => Placed(ShelfId(version1.member.value)))
      val model = EventModel("Library")(events ++ Events((untagged, older)), commands = borrow)
      assertTrue(
        library.validate.isEmpty,
        model.validate == List(
          Violation.UncarriedSubject("eventType:Signed", "Member"),
          Violation.UncarriedSubject("eventType:Placed", "Member")
        )
      )
    ,
    test("metadata holds no personal value, and no field anywhere is named $personal"):
      import JsonComponent.*
      val reserved = event("Reserved")(field("$personal", string).toRecord)
      val personalMetadata =
        given Metadata[Personal[MemberId, String]] = metadata(personal(Member, string))
        val doNothing = command[Borrow]("Noop").decide((_, _, _, _) => Right(Accept(Nil, ())))
        EventModel("Library")(Events(joined), commands = doNothing)
      val reservedMetadata =
        given Metadata[String] = metadata(field("$personal", string).toRecord)
        val doNothing = command[Borrow]("Noop").decide((_, _, _, _) => Right(Accept(Nil, ())))
        EventModel("Library")(Events(joined), commands = doNothing)
      assertTrue(
        EventModel("Library")(events ++ Events(reserved), commands = borrow).validate ==
          List(Violation.ReservedField("eventType:Reserved")),
        personalMetadata.validate == List(Violation.PersonalMetadata("metadata")),
        reservedMetadata.validate == List(Violation.ReservedField("metadata"))
      )
    ,
    test("a personal value holds no other personal value, which its own subject's erasure would leave readable"):
      import JsonComponent.*
      val nested = event("Vouched")(
        (field("member", memberId) :* field("note", personal(Member, personal(Member, string)))).to[Vouched]
      ).tags(event => Member.of(event.member))
      val model = EventModel("Library")(events ++ Events(nested), commands = borrow)
      assertTrue(model.validate == List(Violation.NestedPersonal("eventType:Vouched", "Member")))
    ,
    test("an event type erases only subjects it carries as a tag"):
      import JsonComponent.*
      // Erases the member, then is retagged by the shelf alone, which leaves the member out of its tags
      val departed = event("Departed")((field("member", memberId) :* field("shelf", shelfId)).to[Departed])
        .tags(event => Member.of(event.member))
        .erases(Member)
        .tags(event => Shelf.of(event.shelf))
      val model = EventModel("Library")(events ++ Events(departed), commands = borrow)
      assertTrue(model.validate == List(Violation.UncarriedErasure("eventType:Departed", "Member")))
    ,
    test("a lookup reads a personal value only through revealed, never in the form a store keeps it"):
      import JsonComponent.*
      val Names = projection("Names", by = Member)(Option.empty[Personal[MemberId, String]])
        .on(introduced)((_, event) => Some(event.data.profile.name))
      val names = personal(Member, string).nullable
      object Revealed extends ReadModel(Names, names, version = 1, Inline):
        val byName = lookup(state => Equal(state.revealed, string)).list
      object Kept extends ReadModel(Names, names, version = 1, Inline):
        val byName = lookup(state => Equal(state, names)).list
      val reading = EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = Revealed)
      val keeping = EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = Kept)
      assertTrue(
        reading.validate.isEmpty,
        keeping.validate == List(Violation.PersonalLookup("readModel:Names/lookup:byName", Nil))
      )
    ,
    test("a lookup counts its rows by a personal value, or finds the highest one, only through revealed as well"):
      import JsonComponent.*
      val personalName = personal(Member, string)
      val naming = (field("shelves", collection.list(shelfId).to[Set[ShelfId]]) :*
        field("aliases", collection.list(personalName).to[Set[Personal[MemberId, String]]]) :*
        field("latest", personalName).nullable).to[Naming]
      val Names = projection("Names", by = Member)(Naming(Set.empty, Set.empty, None))
        .on(introduced)((naming, event) => naming.copy(latest = Some(event.data.profile.name)))
      object Revealed extends ReadModel(Names, naming, version = 1, Inline):
        val counted =
          lookup(_ => EmptyTuple).counted(state => Per(state.shelves, shelfId).highest(state.latest.revealed, string))
      object PerAlias extends ReadModel(Names, naming, version = 1, Inline):
        val counted = lookup(_ => EmptyTuple).counted(state => Per(state.aliases, personalName))
      object Latest extends ReadModel(Names, naming, version = 1, Inline):
        val counted =
          lookup(_ => EmptyTuple).counted(state => Per(state.shelves, shelfId).highest(state.latest, personalName))
      def violations(readModel: ReadModel["Names", Naming, MemberId, Delivery.Inline.type, Author]) =
        EventModel("Library")(events, constraints = EmptyTuple, commands = borrow, readModels = readModel).validate
      def refused(field: String) = List(Violation.PersonalLookup("readModel:Names/lookup:counted", List(field)))
      assertTrue(
        violations(Revealed).isEmpty,
        violations(PerAlias) == refused("aliases"),
        violations(Latest) == refused("latest")
      )
    ,
    test("a projection only consumes event types of the event set"):
      // Reads `Stock`, which consumes `BookMoved`, without emitting it
      val count = command[Borrow]("Count")
        .reads(input => (stock = Stock.of(input.shelf)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(Events(shelfBuilt, borrowed, joined, returned), commands = (borrow, count))
      assertTrue(model.validate == List(Violation.UnknownEventType("projection:Stock", "BookMoved")))
    ,
    test("a constraint's claims and releases select through tag selectors their event types declare"):
      import Lockers.*
      // Tags only the locker, so the member's path selects no tag
      val rented = event("LockerRented")(taking)
        .tags(event => Locker.of(event.locker))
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
      val appointed = event("LibrarianAppointed")(hiring).tags(event => Member.of(event.member))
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
    test("what a further step reads belongs to the event model, as what the first one reads does"):
      import Clubs.{events as _, *}
      val Keeping = decisionModel("Keeping", (shelf = Shelf))
        .reads(parameters => (club = Reservations.holder.of(parameters.shelf)))
        .thenReads(state => (roster = Rosters.of(state.club)))
      val Visiting = decisionModel("Visiting", (member = Member))
        .reads(parameters => (member = Belongings.of(parameters.member)))
        .thenReads(state => (clubs = Rosters.of(state.member.clubs)))
        .thenReads(state => (keeping = Keeping((shelf = state.clubs.each.shelf))))
      val visit = command[Quit]("Visit")
        .reads(Visiting)(input => (member = input.member))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val unregistered = EventModel("Clubs")(Clubs.events, commands = visit)
      // Leaves out what only the second step of `Visiting` and of the model it nests consumes
      val unknown = EventModel("Clubs")(
        Events(clubJoined, clubLeft, clubDissolved, shelfReserved),
        constraints = Reservations,
        commands = visit
      )
      assertTrue(
        Clubs.model.validate.isEmpty,
        Clubs.model.decisionModels.map(_.name) == List("Join", "Quit", "Sharing", "Handing", "Keeping"),
        Clubs.model.projections.map(_.name) ==
          List("Dissolutions", "Belongings", "Rosters", "Shelves", "Owners", "Enrolments", "Loans"),
        unregistered.decisionModels.map(_.name) == List("Visiting", "Keeping"),
        unregistered.validate == List(Violation.UnregisteredConstraint("constraint:Reservations")),
        unknown.validate == List(
          Violation.UnknownEventType("projection:Rosters", "ShelfGivenUp"),
          Violation.UnknownEventType("constraint:Reservations", "ShelfGivenUp")
        )
      )
    ,
    test("what an automation reads in a further step belongs to the event model as well"):
      import Clubs.{events as _, *}
      val shelving = automation("Shelving")
        .triggeredBy(bookGiven)
        .reads(event => (club = Rosters.of(event.club)))
        .thenReads(state => (holder = Reservations.holder.of(state.club.shelf)))
        .thenReads(state => (memberships = Enrolments.of(state.club.memberships)))
        .calls(Noticing.Bell)((event, _) => Some(event.data.book))
      val unregistered = EventModel("Clubs")(Clubs.events, EmptyTuple, EmptyTuple, EmptyTuple, shelving)
      // Leaves out what only the constraint consumes, whose holder the second step reads
      val unknown = EventModel("Clubs")(
        Events(clubJoined, clubLeft, bookGiven, shelfReserved, shelfGivenUp),
        constraints = Reservations,
        commands = EmptyTuple,
        readModels = EmptyTuple,
        automations = shelving
      )
      assertTrue(
        Announcing.model.validate.isEmpty,
        Announcing.model.decisionModels.map(_.name) == List("Notice", "AnnounceCard", "AnnounceBook", "Sharing"),
        Announcing.model.projections.map(_.name) ==
          List("Notices", "Membership", "Enrolments", "Phones", "Rosters", "Owners", "Shelves", "Loans"),
        unregistered.projections.map(_.name) == List("Rosters", "Enrolments"),
        unregistered.validate == List(Violation.UnregisteredConstraint("constraint:Reservations")),
        unknown.validate == List(Violation.UnknownEventType("constraint:Reservations", "ClubDissolved"))
      )
    ,
    test("the constraints that guard a command add their rejections to its own, and no two share a name"):
      import Lockers.*
      val clashing = command[Take]("Clash")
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
    ,
    test("a command lists the rejections of its groups in order, and one that two of them share once"):
      import Checks.*
      val visit = command[Borrow]("Visit")
        .rejects(visiting, ShelfPresence.refusals, TooManyLoans, Banned)
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(events, commands = visit)
      assertTrue(
        visit.rejects ==
          List(
            MemberPresence.Unknown,
            MemberPresence.Suspended,
            ShelfPresence.Unknown,
            ShelfFull,
            Banned,
            TooManyLoans
          ),
        model.validate.isEmpty
      )
    ,
    test("no two different rejections of a command share a name, in different groups either"):
      import Checks.*
      val doors = (rejection("ShelfFull"), rejection("DoorClosed"))
      val visit = command[Borrow]("Visit")
        .rejects(MemberPresence.refusals, ShelfPresence.refusals, (doors, Banned))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(events, commands = visit)
      assertTrue(model.validate == List(Violation.DuplicateName("command:Visit/rejection:ShelfFull")))
    ,
    test("the decision models and projections are reached through the automations too, after the commands'"):
      import Noticing.*
      assertTrue(
        model.automations.map(_.name) == List("NoticeLoans", "NoticeRareGifts"),
        model.automation("NoticeLoans").map(_.name) == Some("NoticeLoans"),
        model.automation("Burn").isEmpty,
        model.decisionModels.map(_.name) == List("Notice", "NoticeLoans", "Giving"),
        model.projections.map(_.name) == List("Notices", "Membership", "Loans", "Shelves"),
        model.validate.isEmpty
      )
    ,
    test("an automation issues a command of the event model"):
      import Noticing.*
      val model = EventModel("Noticing")(events, EmptyTuple, borrow, EmptyTuple, noticeLoans)
      assertTrue(model.validate == List(Violation.UndeclaredCommand("automation:NoticeLoans", "Notice")))
    ,
    test("an automation drops only rejections its command can return, those of its guards included"):
      import Noticing.*
      val dropping = automation("NoticeLoans")
        .triggeredBy(borrowed)
        .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
        .drops(AlreadyNoticed, ShelfFull)
        .metadata(_ => automaton)
      val model = EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple, dropping)
      assertTrue(
        model.validate == List(Violation.UnreturnedRejection("automation:NoticeLoans", List("Notice"), "ShelfFull")),
        dropping.dropped == List("AlreadyNoticed", "ShelfFull")
      )
    ,
    test(
      "an automation declares for how long it tries an event, whether it issues a command or not, or never gives up"
    ):
      import Noticing.*
      val rings = automation("RingLoans").triggeredBy(borrowed).calls(Bell)((event, _) => Some(event.data.book))
      val notices = rings.issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
      assertTrue(
        rings.givesUpAfter.isEmpty,
        rings.givesUp(after = 1.day).givesUpAfter == Some(1.day),
        notices.metadata(_ => automaton).givesUpAfter.isEmpty,
        notices.givesUp(after = 1.day).drops(AlreadyNoticed).metadata(_ => automaton).givesUpAfter == Some(1.day),
        rings
          .givesUp(after = 1.day)
          .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
          .metadata(_ => automaton)
          .givesUpAfter == Some(1.day)
      )
    ,
    test("the time an automation tries an event for isn't negative"):
      import Noticing.*
      def validated(after: FiniteDuration) =
        EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, ringLoans.givesUp(after)).validate
      assertTrue(
        validated(after = Duration.Zero).isEmpty,
        validated(after = (-1).second) == List(Violation.NegativeTime("automation:RingLoans", (-1).second))
      )
    ,
    test("an automation's inline model is named after it, so it can't share a name with another decision model"):
      import Noticing.*
      val giving = automation("Giving")
        .triggeredBy(borrowed)
        .reads(event => (loans = Loans.of(event.member)))
        .issues(noticing)((event, _, _) => Some(Notice(event.data.member, event.data.book)))
        .metadata(_ => automaton)
      val model = EventModel("Noticing")(events, EmptyTuple, noticing, EmptyTuple, (noticeRareGifts, giving))
      assertTrue(model.validate == List(Violation.DuplicateName("decisionModel:Giving")))
    ,
    test("no two ports that automations call share a name, while one port called twice is one port"):
      import Noticing.*
      val chime = port("Bell", request = memberId)
      val ringMembers =
        automation("RingMembers").triggeredBy(borrowed).calls(chime)((event, _) => Some(event.data.member))
      val ringAgain = automation("RingAgain").triggeredBy(borrowed).calls(Bell)((event, _) => Some(event.data.book))
      val twice = EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, (ringLoans, ringAgain))
      val clash = EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, (ringLoans, ringMembers))
      assertTrue(
        twice.validate.isEmpty,
        twice.ports.map(_.name) == List("Bell"),
        clash.validate == List(Violation.DuplicateName("port:Bell"))
      )
    ,
    test("the decision models, the projections and the ports are reached through the jobs too, after the automations'"):
      import Wishing.*
      assertTrue(
        model.jobs.map(_.name) == List("OrderBooks", "RemindMembers"),
        model.job("OrderBooks").exists(_ eq orderBooks),
        model.job("Burn").isEmpty,
        model.ports.map(_.name) == List("Supplier"),
        model.decisionModels.map(_.name) == List("Order", "Deny", "Remind", "OrderBooks"),
        model.projections.map(_.name) == List("Orders", "Membership", "Wishes", "Reminding"),
        model.validate.isEmpty
      )
    ,
    test("a job issues commands of the event model, the last one included"):
      import Wishing.*
      val first = EventModel("Wishing")(events, EmptyTuple, denying, OpenWishes, EmptyTuple, orderBooks)
      val last = EventModel("Wishing")(events, EmptyTuple, ordering, OpenWishes, EmptyTuple, orderBooks)
      val violation = Violation.UndeclaredCommand("job:OrderBooks", "Deny")
      assertTrue(
        first.validate == List(Violation.UndeclaredCommand("job:OrderBooks", "Order")),
        last.validate == List(violation),
        violation.message == "job:OrderBooks issues the command Deny, which the event model doesn't declare"
      )
    ,
    test("a job takes its rows from a read model of the event model, not from another one of its name"):
      import JsonComponent.*
      import Wishing.*
      val other = readModel(Wishes, standing, version = 1, Inline)
      val commands = (ordering, denying)
      val without = EventModel("Wishing")(events, EmptyTuple, commands, Reminders, EmptyTuple, orderBooks)
      val namesake = EventModel("Wishing")(events, EmptyTuple, commands, other, EmptyTuple, orderBooks)
      val violation = Violation.UndeclaredReadModel("job:OrderBooks", "Wishes")
      assertTrue(
        without.validate == List(violation),
        namesake.validate == List(violation),
        violation.message == "job:OrderBooks takes rows of the read model Wishes, which the event model doesn't declare"
      )
    ,
    test("a job takes its rows with arguments that every store compares alike"):
      import JsonComponent.*
      import Wishing.*
      object Books extends ReadModel(Wishes, standing, version = 1, Inline):
        val of = lookup(wish => Equal(wish.book, bookId)).due(wish => wish.due)
      def ordersOf(book: BookId) = job("OrderBooks")
        .takes(Books.of)(book)
        .issues(denying)((row, _, _) => Some(Denial(row.key, row.state.member, row.state.book)))
        .givesUp(attempts = 1)(denying)((row, _) => Denial(row.key, row.state.member, row.state.book))
        .metadata(_ => Noticing.automaton)
      def wishing(book: BookId) = EventModel("Wishing")(events, EmptyTuple, denying, Books, EmptyTuple, ordersOf(book))
      val reason = "it holds text with U+0000, which no store holds"
      val violation = Violation.IncomparableArguments("job:OrderBooks", "of", reason)
      assertTrue(
        wishing(BookId("1")).validate.isEmpty,
        wishing(BookId("1\u0000")).validate == List(violation),
        violation.message == "job:OrderBooks takes rows through the lookup of, which can't compare the argument it is " +
          "given: it holds text with U+0000, which no store holds"
      )
    ,
    test("a job drops only rejections that one of its two commands can return"):
      import Wishing.*
      val deny = job("DenyWishes")
        .takes(OpenWishes.byUrgency)(true)
        .issues(reminding)((row, _, _) => Some(Reminder(row.state.member, row.state.due)))
        .drops(AlreadyOrdered, LongAgo, ShelfFull)
        .givesUp(attempts = 1)(denying)((row, _) => Denial(row.key, row.state.member, row.state.book))
        .metadata(_ => Noticing.automaton)
      val model = EventModel("Wishing")(events, EmptyTuple, (denying, reminding), OpenWishes, EmptyTuple, deny)
      val violation = Violation.UnreturnedRejection("job:DenyWishes", List("Remind", "Deny"), "ShelfFull")
      assertTrue(
        model.validate == List(violation),
        violation.message == "job:DenyWishes drops the rejection ShelfFull, which neither Remind nor Deny can return"
      )
    ,
    test("a port that a job and an automation call is one port, and two of one name are refused"):
      import Wishing.*
      def ringing[N <: String](bell: Port[N, BookId, ?]) =
        automation("Ring").triggeredBy(wished).calls(bell)((event, _) => Some(event.data.book))
      val namesake = port("Supplier", request = bookId)
      val commands = (ordering, denying)
      val twice = EventModel("Wishing")(events, EmptyTuple, commands, OpenWishes, ringing(Supplier), orderBooks)
      val clash = EventModel("Wishing")(events, EmptyTuple, commands, OpenWishes, ringing(namesake), orderBooks)
      assertTrue(
        twice.ports == List(Supplier),
        twice.validate.isEmpty,
        clash.validate == List(Violation.DuplicateName("port:Supplier"))
      )
    ,
    test("an automation and a job share no name, since both run under it"):
      import scala.compiletime.testing.typeCheckErrors
      val shared = typeCheckErrors("""
        import Wishing.*
        val ring = automation("OrderBooks").triggeredBy(wished).calls(Supplier)((event, _) => Some(event.data.book))
        EventModel("Wishing")(Wishing.events, EmptyTuple, (ordering, denying), OpenWishes, ring, orderBooks)
      """)
      val twice = typeCheckErrors("""
        import Wishing.*
        EventModel("Wishing")(Wishing.events, EmptyTuple, EmptyTuple, EmptyTuple, EmptyTuple, (orderBooks, orderBooks))
      """)
      assertTrue(
        DeclarationTest.messages(shared) == "Two of the automations and jobs are named OrderBooks",
        DeclarationTest.messages(twice) == "Two jobs are named OrderBooks"
      )
    ,
    test("a read model is kept by the tag type its events are tagged with, not by another one of its name"):
      import JsonComponent.*
      val Placing = projection("Placing", by = Occupied)(0).on(placed)((count, _) => count + 1)
      val model = EventModel("Library")(
        Events(placed),
        constraints = EmptyTuple,
        commands = EmptyTuple,
        readModels = readModel(Placing, int, version = 1, Async)
      )
      val violation = Violation.DuplicateTagType("Shelf", List(List("eventType:Placed"), List("projection:Placing")))
      assertTrue(
        model.validate == List(violation),
        violation.message == "Different tag types are named Shelf, one in eventType:Placed, another in " +
          "projection:Placing: declare it once, with one schema, and refer to that one"
      )
    ,
    test("event types that carry a tag type of one name carry the same one"):
      val filled = event("Filled")(location).tags(event => Occupied.of(event.shelf))
      val model = EventModel("Library")(Events(placed, filled, shelfBuilt), commands = EmptyTuple)
      assertTrue(
        model.validate == List(
          Violation.DuplicateTagType(
            "Shelf",
            List(List("eventType:Placed", "eventType:ShelfBuilt"), List("eventType:Filled"))
          )
        )
      )
    ,
    test("a decision model takes parameters of the tag type its events are tagged with, however many it takes"):
      val Placing = projection("Placing", by = Shelf)(0).on(placed)((count, _) => count + 1)
      val One = decisionModel("One", (shelf = Occupied)).reads(parameters => (placed = Placing.of(parameters.shelf)))
      val Optional =
        decisionModel("Optional", (shelf = Occupied.optional)).reads(parameters =>
          (placed = Placing.of(parameters.shelf))
        )
      val Each =
        decisionModel("Each", (shelf = Occupied.each)).reads(parameters => (placed = Placing.of(parameters.shelf)))
      // Nests the others, which are reached through it alone
      val All = decisionModel("All", (shelf = Shelf, few = Shelf.optional, many = Shelf.each)).reads(parameters =>
        (
          one = One((shelf = parameters.shelf)),
          optional = Optional((shelf = parameters.few)),
          each = Each((shelf = parameters.many))
        )
      )
      val inspect = command[Borrow]("Inspect")
        .reads(input => (loans = Placing.of(input.shelf)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val nest = command[Nesting]("Nest")
        .reads(All)(input => (shelf = input.shelf, few = input.few, many = input.many))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(Events(placed), commands = (inspect, nest))
      assertTrue(
        model.validate == List(
          Violation.DuplicateTagType(
            "Shelf",
            List(
              List("eventType:Placed", "decisionModel:Inspect", "decisionModel:All", "projection:Placing"),
              List("decisionModel:One", "decisionModel:Optional", "decisionModel:Each")
            )
          )
        )
      )
    ,
    test("a constraint is over the values and the holders its events are tagged with"):
      import JsonComponent.*
      import Lockers.*
      val Numbered = tagType("Locker", string(std.text.required).to[LockerId])
      val Known = subject("Member", string(std.text.required).to[MemberId])
      val renting = unique("Renting", value = Numbered, holder = Known)
        .claimedBy(lockerTaken)(value = _.locker, holder = _.member)
        .rejects("Rented")
      // Reads the holders of a constraint that the event model doesn't register
      val claim = command[Take]("Claim")
        .reads(input => (holder = renting.holder.of(input.locker)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val registered = EventModel("Lockers")(Events(lockerTaken), constraints = renting, commands = take)
      val read = EventModel("Lockers")(Events(lockerTaken), commands = claim)
      assertTrue(
        registered.validate == List(
          Violation.DuplicateTagType("Locker", List(List("eventType:LockerTaken"), List("constraint:Renting"))),
          Violation.DuplicateTagType("Member", List(List("eventType:LockerTaken"), List("constraint:Renting")))
        ),
        read.validate == List(
          Violation.DuplicateTagType(
            "Locker",
            List(List("eventType:LockerTaken"), List("constraint:Renting", "decisionModel:Claim"))
          ),
          Violation.DuplicateTagType("Member", List(List("eventType:LockerTaken"), List("constraint:Renting"))),
          Violation.UnregisteredConstraint("constraint:Renting")
        )
      )
    ,
    test("a personal value belongs to the subject its event is tagged with, in every version and every row"):
      import JsonComponent.*
      val Known = subject("Member", string(std.text.required).to[MemberId])
      val renamed = event("Renamed")(
        (field("member", memberId) :* field("name", personal(Known, string))).to[Renamed]
      ).tags(event => Member.of(event.member))
      // Held names in its first version only, somewhere within its data
      val left = event("Left", version = 2)(field("member", memberId).toRecord.to[Joined])
        .tags(event => Member.of(event.member))
        .upcastFrom(1, field("names", collection.list(personal(Known, string).nullable)).toRecord)(_ =>
          Joined(MemberId("ada"))
        )
      val Names = projection("Names", by = Member)(Option.empty[Personal[MemberId, String]])
        .on(introduced)((_, event) => Some(event.data.profile.name))
      val names = readModel(Names, personal(Known, string).nullable, version = 1, Inline)
      val departed = event("Departed")((field("member", memberId) :* field("shelf", shelfId)).to[Departed])
        .tags(event => Member.of(event.member))
        .erases(Known)
      val model = EventModel("Library")(
        Events(introduced, renamed, left, departed),
        constraints = EmptyTuple,
        commands = EmptyTuple,
        readModels = names
      )
      assertTrue(
        model.validate == List(
          Violation.DuplicateTagType(
            "Member",
            List(
              List(
                "eventType:Introduced",
                "eventType:Renamed",
                "eventType:Left",
                "eventType:Departed",
                "projection:Names"
              ),
              List("eventType:Renamed", "eventType:Left", "eventType:Departed", "readModel:Names")
            )
          )
        )
      )
    ,
    test("a tag type with values isn't the bare one of its name"):
      import Noticing.*
      val Scarce = tagType("Rare", shelfId)
      val Counting = projection("Counting", by = Scarce)(0).on(donated)((count, _) => count + 1)
      val bestowed = event("Bestowed")(location).tags(event => Scarce.of(event.shelf))
      // No event it is triggered by carries the bare tag, only one with a value
      val ringRare = automation("RingRare").triggeredBy(bestowed, Rare).calls(Bell)((_, _) => None)
      val keeping = EventModel("Library")(
        Events(donated),
        constraints = EmptyTuple,
        commands = EmptyTuple,
        readModels = readModel(Counting, JsonComponent.int, version = 1, Async)
      )
      val ringing = EventModel("Library")(Events(bestowed), EmptyTuple, EmptyTuple, EmptyTuple, ringRare)
      assertTrue(
        keeping.validate ==
          List(Violation.DuplicateTagType("Rare", List(List("eventType:Donated"), List("projection:Counting")))),
        ringing.validate ==
          List(Violation.DuplicateTagType("Rare", List(List("eventType:Bestowed"), List("automation:RingRare"))))
      )
    ,
    test("a bare value is of the tag type its events are tagged with, not of one with values of its name"):
      import Staff.*
      val Employed = tagType("Librarian", memberId)
      val hired = event("Hired")(hiring).tags(event => (Member.of(event.member), Employed.of(event.member)))
      val staffing = atMostOne("Staffing", value = Librarian, holder = Member)
        .claimedBy(hired)(holder = _.member)
        .rejects("Staffed")
      val model = EventModel("Staff")(Events(hired), constraints = staffing, commands = EmptyTuple)
      assertTrue(
        model.validate ==
          List(Violation.DuplicateTagType("Librarian", List(List("eventType:Hired"), List("constraint:Staffing"))))
      )
    ,
    test("a tag type is the same one however often it is declared, as long as its schema is"):
      import JsonComponent.*
      def shelf = tagType("Shelf", shelfId)
      def counting(tagType: TagType["Shelf", ShelfId]) =
        val Placing = projection("Placing", by = tagType)(0).on(placed)((count, _) => count + 1)
        EventModel("Library")(
          Events(placed),
          constraints = EmptyTuple,
          commands = EmptyTuple,
          readModels = readModel(Placing, int, version = 1, Async)
        )
      // otter builds a text that nothing constrains anew each time, but always the same
      def plain = tagType("Plain", string)
      def constrained = tagType("Plain", string(std.text.required))
      def texts(first: TagType["Plain", String], second: TagType["Plain", String]) =
        val written = event("Written")(string).tags(text => first.of(text))
        val read = event("Read")(string).tags(text => second.of(text))
        EventModel("Texts")(Events(written, read), commands = EmptyTuple)
      val once = constrained
      assertTrue(
        counting(shelf).validate.isEmpty,
        counting(Shelf.description("Where books are")).validate.isEmpty,
        counting(subject("Shelf", shelfId)).validate.isEmpty,
        texts(plain, plain).validate.isEmpty,
        texts(once, once).validate.isEmpty,
        // Functions can't be compared, so what may differ is taken to differ
        texts(constrained, constrained).validate ==
          List(Violation.DuplicateTagType("Plain", List(List("eventType:Written"), List("eventType:Read"))))
      )
    ,
    test("a command emits the event type of the event set, not another one of its name"):
      import JsonComponent.*
      // Carries no tag, so nothing that is kept by the member would find what the command emits
      val untagged = event("Joined")(field("member", memberId).toRecord.to[Joined])
      val enrol = command[Joined]("Enrol")
        .emits(untagged)
        .decide((input, _, _, _) => Right(Accept(List(untagged(input)), ())))
      // Emits either, so it refers to both
      val both = command[Joined]("Both")
        .emits(joined, untagged)
        .decide((input, _, _, _) => Right(Accept(List(joined(input), untagged(input)), ())))
      val violation = Violation.DuplicateEventType("Joined", List(List("events"), List("command:Enrol")))
      assertTrue(
        EventModel("Library")(events, commands = (borrow, enrol)).validate == List(violation),
        EventModel("Library")(events, commands = both).validate ==
          List(Violation.DuplicateEventType("Joined", List(List("events", "command:Both"), List("command:Both")))),
        violation.message == "Different event types are named Joined, one in events, another in command:Enrol: " +
          "declare it once and refer to that one"
      )
    ,
    test("a projection handles the event types of the event set, whatever reads it"):
      import JsonComponent.*
      // Reads another text as the shelf, and is upcast from another first version
      val rebuilt = event("Placed", version = 2)(field("place", shelfId).toRecord.to[Placed])
        .tags(event => Shelf.of(event.shelf))
        .upcastFrom(1, location)(version1 => Placed(version1.shelf))
      val Placing = projection("Placing", by = Shelf)(0).on(placed)((count, _) => count + 1)
      val Rebuilding = projection("Rebuilding", by = Shelf)(0).on(rebuilt)((count, _) => count + 1)
      val Totals = projection("Totals", global)(0).on(rebuilt)((count, _) => count + 1)
      // Reads one of them through the model it nests alone
      val Nested =
        decisionModel("Nested", (shelf = Shelf)).reads(parameters => (built = Rebuilding.of(parameters.shelf)))
      val Both = decisionModel("Both", (shelf = Shelf)).reads(parameters =>
        (placed = Placing.of(parameters.shelf), nested = Nested((shelf = parameters.shelf)))
      )
      val inspect = command[Borrow]("Inspect")
        .reads(Both)(input => (shelf = input.shelf))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val model = EventModel("Library")(
        Events(placed),
        constraints = EmptyTuple,
        commands = inspect,
        readModels = readModel(Totals, int, version = 1, Async)
      )
      assertTrue(
        model.validate == List(
          Violation.DuplicateEventType(
            "Placed",
            List(List("events", "projection:Placing"), List("projection:Rebuilding", "projection:Totals"))
          )
        )
      )
    ,
    test("a constraint is claimed and released by the event types of the event set, registered or only read"):
      import Lockers.*
      val taken = event("LockerTaken")(taking).tags(event => (Locker.of(event.locker), Member.of(event.member)))
      val left = event("MemberLeft")(taking).tags(event => Member.of(event.member))
      val renting = unique("Renting", value = Locker, holder = Member)
        .claimedBy(taken)(value = _.locker, holder = _.member)
        .releasedBy(lockerFreed)(value = _.locker, holder = _.member)
        .releasedBy(left)(holder = _.member)
        .rejects("Rented")
      val rent = command[Take]("Rent")
        .reads(input => (holder = renting.holder.of(input.locker)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val registered = EventModel("Lockers")(events, constraints = (Occupancy, renting), commands = take)
      val read = EventModel("Lockers")(events, constraints = Occupancy, commands = rent)
      assertTrue(
        registered.validate == List(
          Violation.DuplicateEventType(
            "LockerTaken",
            List(List("events", "command:Take", "constraint:Occupancy"), List("constraint:Renting"))
          ),
          Violation.DuplicateEventType(
            "MemberLeft",
            List(List("events", "constraint:Occupancy"), List("constraint:Renting"))
          )
        ),
        read.validate == List(
          Violation.DuplicateEventType(
            "LockerTaken",
            List(List("events", "constraint:Occupancy"), List("constraint:Renting"))
          ),
          Violation.DuplicateEventType(
            "MemberLeft",
            List(List("events", "constraint:Occupancy"), List("constraint:Renting"))
          ),
          Violation.UnregisteredConstraint("constraint:Renting")
        )
      )
    ,
    test("an automation is triggered by the event types of the event set"):
      import Noticing.*
      val lent = event("Borrowed")(borrowInput).tags(event => Member.of(event.member))
      val ringLent = automation("RingLent").triggeredBy((joined, lent)).calls(Bell)((_, _) => None)
      val model = EventModel("Noticing")(events, EmptyTuple, EmptyTuple, EmptyTuple, (ringLoans, ringLent))
      assertTrue(
        model.validate == List(
          Violation.DuplicateEventType(
            "Borrowed",
            List(List("events", "automation:RingLoans"), List("automation:RingLent"))
          )
        )
      )
    ,
    test("an event type is the one it was declared as, so whatever is declared on it afterwards makes another one"):
      import JsonComponent.*
      def declared = event("Joined")(field("member", memberId).toRecord.to[Joined])
        .tags(event => Member.of(event.member))
      def enrolling(eventType: EventType["Joined", Joined, "Member"]) =
        val enrol = command[Joined]("Enrol")
          .emits(eventType)
          .decide((input, _, _, _) => Right(Accept(List(eventType(input)), ())))
        EventModel("Library")(Events(joined), commands = enrol).validate
      val violation = Violation.DuplicateEventType("Joined", List(List("events"), List("command:Enrol")))
      assertTrue(
        enrolling(joined).isEmpty,
        enrolling(declared) == List(violation),
        enrolling(joined.description("A member joined")) == List(violation),
        enrolling(joined.erases(Member)) == List(violation)
      )
  )
