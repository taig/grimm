package io.taig.grimm

import cats.Id
import cats.data.NonEmptySet
import io.taig.grimm.Clubs.*
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Lockers.Book
import io.taig.otter.component.JsonComponent.*
import zio.test.*

import java.time.Instant
import java.util.UUID
import scala.collection.mutable.ListBuffer

/** Decisions that read in steps, as the pure interpreter reads them. */
object StepsTest extends ZIOSpecDefault:
  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val chess: ClubId = ClubId("chess")
  val poetry: ClubId = ClubId("poetry")
  val front: ShelfId = ShelfId("front")
  val back: ShelfId = ShelfId("back")

  /** The membership of `member` in `club`, one per pair. */
  def joining(member: MemberId, club: ClubId): Emitted["ClubJoined"] =
    clubJoined(ClubJoined(MembershipId(s"${member.value} in $club"), club, member))

  /** The end of the membership that [[joining]] began. */
  def leaving(member: MemberId, club: ClubId): Emitted["ClubLeft"] =
    clubLeft(ClubLeft(MembershipId(s"${member.value} in $club"), club, member))

  /** `emitted` as the store would hand it back: at a position, with an id and a time recorded. */
  def stored(emitted: Emitted[String]*): List[Event[Any, Author]] = emitted.toList.zipWithIndex.map: (event, index) =>
    Event(
      id = new UUID(0, index.toLong),
      eventType = event.eventType.name,
      data = event.data,
      tags = event.tags,
      position = Position(index.toLong + 1),
      recorded = Instant.EPOCH,
      metadata = Author(member = None)
    )

  /** What `command` reads from `history`: the items of each read it makes, one after the other, and those of the
    * condition it appends on.
    */
  def executed[I, S, E <: String, Rej <: Rejected[String]](
      command: Command[?, I, Unit, S, E, Rej, NamedTuple.Empty, Author],
      input: I,
      history: List[Event[Any, Author]]
  ): (reads: List[Set[QueryItem]], condition: Set[QueryItem]) =
    val reads = ListBuffer.empty[Set[QueryItem]]
    val decision = Interpreter
      .execute[Id, model.type, I, Unit, S, E, Rej, NamedTuple.Empty, Author](model)(command)(
        input,
        NamedTuple.Empty,
        Author(member = None)
      ): items =>
        reads += items.toList.toSet
        history.filter(event => items.exists(_.matches(event.eventType, event.tags)))
    val condition = decision.toOption
      .flatMap(_.condition)
      .fold(Set.empty[QueryItem]):
        case Query.Items(items) => items.toList.toSet
        case Query.All          => Set.empty
    (reads = reads.toList, condition = condition)

  /** What the reads of [[quit]] select: the member's clubs, a club's roster and a shelf's books. */
  def belongings(member: MemberId): QueryItem =
    QueryItem(NonEmptySet.of("ClubJoined", "ClubLeft"), Set(Tag("Member", member.value)))

  def roster(club: ClubId): QueryItem =
    QueryItem(NonEmptySet.of("ClubJoined", "ClubLeft", "ShelfReserved", "ShelfGivenUp"), Set(Tag("Club", s"$club")))

  def shelf(shelf: ShelfId): QueryItem =
    QueryItem(NonEmptySet.of("ShelfBuilt", "Borrowed", "Returned"), Set(Tag("Shelf", shelf.value)))

  /** Where a club's books are: at the back, with everybody's, until it reserves a shelf. So this names a shelf before
    * it has seen any event, which a step after it must not read by.
    */
  val Places = projection("Places", by = Club)(back).on(shelfReserved)((_, event) => event.data.shelf)

  /** What the read of [[Places]] selects. */
  def place(club: ClubId): QueryItem = QueryItem(NonEmptySet.of("ShelfReserved"), Set(Tag("Club", s"$club")))

  /** Where a club keeps its books, and how many are there. */
  val Placing = decisionModel("Placing", (club = Club))
    .reads(parameters => (place = Places.of(parameters.club)))
    .thenReads(state => (shelf = Shelves.of(state.place)))

  final case class Located(book: BookId)

  /** Every member who ever joined a club, whose state is a list of named tuples rather than of case classes. */
  val Enrolled = projection("Enrolled", global)(List.empty[(club: ClubId, member: MemberId)])
    .on(clubJoined)((enrolled, event) => (club = event.data.club, member = event.data.member) :: enrolled)

  /** A club's books. A club exists once it has a member, so nothing handles a book given to one that has none yet. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val Collections = projection("Collections", by = Club)(Option.empty[Set[BookId]])
    .on(clubJoined)((collection, _) => collection.orElse(Some(Set.empty)))
    .on(bookGiven): (collection, event) =>
      collection match
        case Some(books) => Some(books + event.data.book)
        case None        => throw IllegalStateException(s"No club ${event.data.club} yet")

  override def spec: Spec[TestEnvironment, Any] = suite("StepsTest")(
    test("each step reads by what the steps before it found, and the state holds what all of them read"):
      val state = Interpreter.state(quit)(
        Quit(alice),
        stored(
          shelfBuilt(ShelfBuilt(front, capacity = 3)),
          shelfBuilt(ShelfBuilt(back, capacity = 5)),
          joining(alice, chess),
          joining(alice, poetry),
          joining(bob, chess),
          // Only chess reserved a shelf, and nobody of alice's clubs the one at the back
          shelfReserved(ShelfReserved(front, chess)),
          borrowed(Borrowed(bob, BookId("1"), Location(front)))
        )
      )
      val memberships = state.clubs.map((club, roster) => club -> roster.memberships.size)
      assertTrue(
        state.member == Belonging(Set(chess, poetry)),
        memberships == Map(chess -> 2, poetry -> 1),
        state.shelves == Map(front -> ShelfState(capacity = 3, taken = 1))
      )
    ,
    test("what is reached through something optional is optional in the state, and once however often it is"):
      val lending = Lend(BookId("1"), alice)
      val shelved = shelfBuilt(ShelfBuilt(front, capacity = 3))
      val owned = bookGiven(BookGiven(BookId("1"), chess))
      val reserved = shelfReserved(ShelfReserved(front, chess))
      val unowned = Interpreter.state(lend)(lending, stored(shelved, reserved))
      val unreserved = Interpreter.state(lend)(lending, stored(shelved, owned))
      val shared = Interpreter.state(lend)(lending, stored(shelved, owned, reserved))
      val absent: Option[Roster] = unowned.club
      val shelf: Option[ShelfState] = shared.shelf
      assertTrue(
        absent.isEmpty,
        unowned.shelf.isEmpty,
        unreserved.club == Some(Roster(Set.empty, shelf = None)),
        unreserved.shelf.isEmpty,
        shelf == Some(ShelfState(capacity = 3, taken = 0))
      )
    ,
    test("what is reached through each of several is a map without what is absent, optional if the several are"):
      val lending = Lend(BookId("1"), alice)
      val owned = bookGiven(BookGiven(BookId("1"), chess))
      val unowned = Interpreter.state(lend)(lending, stored(joining(alice, chess)))
      val empty = Interpreter.state(lend)(lending, stored(owned))
      val shared = Interpreter.state(lend)(
        lending,
        stored(
          owned,
          joining(alice, chess),
          joining(bob, chess),
          joining(bob, poetry),
          borrowed(Borrowed(bob, BookId("2"), Location(back)))
        )
      )
      val loans: Option[Map[MemberId, Int]] = shared.loans
      assertTrue(
        unowned.memberships.isEmpty,
        unowned.loans.isEmpty,
        empty.memberships == Some(Map.empty),
        empty.loans == Some(Map.empty),
        loans == Some(Map(alice -> 0, bob -> 1))
      )
    ,
    test("the holders of a constraint's value are read in a step for one key, an optional one and each of several"):
      val holding = command("Holding", input = field("member", memberId).toRecord.to[Quit])
        .reads(input => (member = Belongings.of(input.member)))
        .thenReads(state => (clubs = Rosters.of(state.member.clubs)))
        // Which club holds each shelf, and then that club's roster, for the shelves some club holds
        .thenReads(state => (holders = Reservations.holder.of(state.clubs.each.shelf)))
        .thenReads(state => (rosters = Rosters.of(state.holders.each)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val shelving = command("Shelving", input = field("book", bookId).toRecord.to[Located])
        .reads(input => (book = Owners.of(input.book)))
        .thenReads(state => (club = Rosters.of(state.book.club)))
        .thenReads(state => (holder = Reservations.holder.of(state.club.present.shelf)))
        .thenReads(state => (roster = Rosters.of(state.holder)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val history = stored(
        joining(alice, chess),
        joining(alice, poetry),
        bookGiven(BookGiven(BookId("1"), chess)),
        bookGiven(BookGiven(BookId("2"), poetry)),
        shelfReserved(ShelfReserved(front, chess)),
        shelfReserved(ShelfReserved(back, poetry)),
        // Gives up the shelf at the back by naming the club alone, which only the holder's own read finds
        clubDissolved(ClubDissolved(poetry))
      )
      val held = Interpreter.state(holding)(Quit(alice), history)
      val holders: Map[ShelfId, Option[ClubId]] = held.holders
      val rosters: Map[ClubId, Roster] = held.rosters
      val shelved = Interpreter.state(shelving)(Located(BookId("1")), history)
      val released = Interpreter.state(shelving)(Located(BookId("2")), history)
      val unowned = Interpreter.state(shelving)(Located(BookId("3")), history)
      val holder: Option[Option[ClubId]] = shelved.holder
      val roster: Option[Roster] = shelved.roster
      assertTrue(
        holders == Map(front -> Some(chess), back -> None),
        rosters.keySet == Set(chess),
        holder == Some(Some(chess)),
        roster.map(_.shelf) == Some(Some(front)),
        released.holder == Some(None),
        released.roster.isEmpty,
        unowned.holder.isEmpty
      )
    ,
    test("a model nested in a step has the shape of what it is bound to, and its own steps"):
      val OfBook = decisionModel("OfBook", (book = Book))
        .reads(parameters => (book = Owners.of(parameters.book)))
        .thenReads(state => (keeping = Keeping((club = state.book.club))))
        // Into the state of the nested model, whose names only its type knows
        .thenReads(state => (again = Shelves.of(state.keeping.present.roster.present.shelf)))
      val OfMember = decisionModel("OfMember", (member = Member))
        .reads(parameters => (member = Belongings.of(parameters.member)))
        .thenReads(state => (keeping = Keeping((club = state.member.clubs))))
        .thenReads(state => (again = Shelves.of(state.keeping.each.roster.each.shelf)))
      val ofBook = command("OfBook", input = field("book", bookId).toRecord.to[Located])
        .reads(OfBook)(input => (book = input.book))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val ofMember = command("OfMember", input = field("member", memberId).toRecord.to[Quit])
        .reads(OfMember)(input => (member = input.member))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val history = stored(
        shelfBuilt(ShelfBuilt(front, capacity = 3)),
        joining(alice, poetry),
        joining(alice, chess),
        bookGiven(BookGiven(BookId("1"), chess)),
        shelfReserved(ShelfReserved(front, chess))
      )
      val shelf = ShelfState(capacity = 3, taken = 0)
      val owned = Interpreter.state(ofBook)(Located(BookId("1")), history)
      val unowned = Interpreter.state(ofBook)(Located(BookId("2")), history)
      val joined = Interpreter.state(ofMember)(Quit(alice), history)
      val keeping: Option[(roster: Roster, shelf: Option[ShelfState])] = owned.keeping
      val clubs: Map[ClubId, (roster: Roster, shelf: Option[ShelfState])] = joined.keeping
      assertTrue(
        keeping.map(_.shelf) == Some(Some(shelf)),
        owned.again == Some(shelf),
        unowned.keeping.isEmpty,
        unowned.again.isEmpty,
        clubs.map((club, keeping) => club -> keeping.shelf) == Map(chess -> Some(shelf), poetry -> None),
        joined.again == Map(front -> shelf)
      )
    ,
    test("a model nested in a step is bound to what is optional and to several at once, and has the shape of both"):
      val Meeting = decisionModel("Meeting", (host = Club, guest = Club))
        .reads(parameters => (host = Rosters.of(parameters.host), guest = Rosters.of(parameters.guest)))
      val Meetings = decisionModel("Meetings", (book = Book, member = Member))
        .reads(parameters => (book = Owners.of(parameters.book), member = Belongings.of(parameters.member)))
        .thenReads(state => (meetings = Meeting(host = state.book.club, guest = state.member.clubs)))
      val meet = command("Meet", input = (field("book", bookId) :* field("member", memberId)).to[Lend])
        .reads(Meetings)(input => (book = input.book, member = input.member))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val history = stored(
        joining(bob, chess),
        shelfReserved(ShelfReserved(front, chess)),
        joining(alice, poetry),
        joining(bob, poetry),
        bookGiven(BookGiven(BookId("1"), chess))
      )
      val owned = Interpreter.state(meet)(Lend(BookId("1"), bob), history)
      val unowned = Interpreter.state(meet)(Lend(BookId("2"), bob), history)
      val meetings: Option[Map[ClubId, (host: Roster, guest: Roster)]] = owned.meetings
      // The host is the book's club for each of the guests, which the states are under
      val shelves = meetings.map(_.map((club, meeting) => club -> meeting.host.shelf))
      val guests = meetings.map(_.map((club, meeting) => club -> meeting.guest.memberships.size))
      assertTrue(
        shelves == Some(Map(chess -> Some(front), poetry -> Some(front))),
        guests == Some(Map(chess -> 1, poetry -> 2)),
        unowned.meetings.isEmpty
      )
    ,
    test("a model nested in a step takes an optional parameter's value and a set for one of each as they are"):
      val history = stored(
        shelfBuilt(ShelfBuilt(front, capacity = 3)),
        joining(alice, chess),
        bookGiven(BookGiven(BookId("1"), chess)),
        shelfReserved(ShelfReserved(front, chess)),
        borrowed(Borrowed(alice, BookId("2"), Location(front)))
      )
      val Reading = decisionModel("Reading", (shelf = Shelf.optional, members = Member.each))
        .reads(parameters => (shelf = Shelves.of(parameters.shelf), loans = Loans.of(parameters.members)))
      val OfBook = decisionModel("OfBook", (book = Book))
        .reads(parameters => (book = Owners.of(parameters.book)))
        .thenReads(state => (club = Rosters.of(state.book.club)))
        // Read as it is, as a step reads a global projection by nothing it found
        .thenReads(_ => (enrolled = Enrolled))
        .thenReads(state => (reading = Reading(shelf = state.club.present.shelf, members = state.enrolled.each.member)))
      val ofBook = command("OfBook", input = field("book", bookId).toRecord.to[Located])
        .reads(OfBook)(input => (book = input.book))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val state = Interpreter.state(ofBook)(Located(BookId("1")), history)
      val unowned = Interpreter.state(ofBook)(Located(BookId("9")), history)
      val reading: (shelf: Option[ShelfState], loans: Map[MemberId, Int]) = state.reading
      assertTrue(
        reading == (shelf = Some(ShelfState(capacity = 3, taken = 1)), loans = Map(alice -> 1)),
        unowned.reading == (shelf = None, loans = Map(alice -> 1))
      )
    ,
    test("a step folds what it reads from the first event on, never the part of it that an earlier step read"):
      val collecting = command("Collecting", input = field("book", bookId).toRecord.to[Located])
        .reads(input => (book = Owners.of(input.book)))
        .thenReads(state => (collection = Collections.of(state.book.club)))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val state = Interpreter.state(collecting)(
        Located(BookId("1")),
        stored(joining(alice, chess), bookGiven(BookGiven(BookId("1"), chess)))
      )
      assertTrue(state.collection == Some(Some(Set(BookId("1")))))
    ,
    test("the condition holds what every step reads, by the keys that the steps before it found"):
      val history = stored(
        shelfBuilt(ShelfBuilt(front, capacity = 3)),
        joining(alice, chess),
        joining(alice, poetry),
        shelfReserved(ShelfReserved(front, chess))
      )
      assertTrue(
        executed(quit, Quit(alice), history).condition == Set(
          belongings(alice),
          roster(chess),
          roster(poetry),
          shelf(front)
        ),
        // Nothing to read by, so the condition is on the first step alone
        executed(quit, Quit(bob), history).condition == Set(belongings(bob))
      )
    ,
    test("the condition holds what a nested model reads in every step, bound to something optional and to several"):
      val history = stored(
        shelfBuilt(ShelfBuilt(front, capacity = 1)),
        shelfBuilt(ShelfBuilt(back, capacity = 1)),
        shelfReserved(ShelfReserved(front, chess)),
        shelfReserved(ShelfReserved(back, poetry)),
        bookGiven(BookGiven(BookId("1"), chess)),
        joining(alice, poetry)
      )
      val owner = QueryItem(NonEmptySet.of("BookGiven", "BookTakenBack"), Set(Tag("Book", "1")))
      assertTrue(
        executed(handOver, HandOver(BookId("1"), alice), history).condition ==
          Set(owner, belongings(alice), roster(chess), shelf(front), roster(poetry), shelf(back))
      )
    ,
    test("a model nested in a further step reads each of its steps once, by what the step before it found"):
      val OfMember = decisionModel("OfMember", (member = Member))
        .reads(parameters => (member = Belongings.of(parameters.member)))
        .thenReads(state => (placing = Placing((club = state.member.clubs))))
      val ofMember = command("OfMember", input = field("member", memberId).toRecord.to[Quit])
        .reads(OfMember)(input => (member = input.member))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val history = stored(joining(alice, chess), shelfReserved(ShelfReserved(front, chess)))
      assertTrue(
        executed(ofMember, Quit(alice), history).reads ==
          List(Set(belongings(alice)), Set(place(chess)), Set(shelf(front)))
      )
    ,
    test("a model nested twice reads each of its steps once as well, as it does when it is read on its own"):
      // The poetry club's until it is given to a club, so the step in between names a key before any event, too
      val Homes = projection("Homes", by = Book)(poetry).on(bookGiven)((_, event) => event.data.club)
      val Borrowings = projection("Borrowings", by = Member)(Option.empty[BookId])
        .on(borrowed)((_, event) => Some(event.data.book))
      val Housing = decisionModel("Housing", (book = Book))
        .reads(parameters => (home = Homes.of(parameters.book)))
        .thenReads(state => (placing = Placing((club = state.home))))
      val Borrowing = decisionModel("Borrowing", (member = Member))
        .reads(parameters => (book = Borrowings.of(parameters.member)))
        .thenReads(state => (housing = Housing((book = state.book))))
      val nested = command("Borrowing", input = field("member", memberId).toRecord.to[Quit])
        .reads(Borrowing)(input => (member = input.member))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val alone = command("Housing", input = field("book", bookId).toRecord.to[Located])
        .reads(Housing)(input => (book = input.book))
        .decide((_, _, _, _) => Right(Accept(Nil, ())))
      val history = stored(
        joining(alice, chess),
        shelfReserved(ShelfReserved(front, chess)),
        bookGiven(BookGiven(BookId("1"), chess)),
        borrowed(Borrowed(alice, BookId("1"), Location(front)))
      )
      val borrowing = QueryItem(NonEmptySet.of("Borrowed"), Set(Tag("Member", "alice")))
      val housing = List(
        Set(QueryItem(NonEmptySet.of("BookGiven"), Set(Tag("Book", "1")))),
        Set(place(chess)),
        Set(shelf(front))
      )
      assertTrue(
        executed(alone, Located(BookId("1")), history).reads == housing,
        executed(nested, Quit(alice), history).reads == Set(borrowing) :: housing
      )
    ,
    test("a key that was found and then lost again is neither in the state nor in the condition"):
      val history = stored(
        joining(alice, chess),
        shelfReserved(ShelfReserved(front, chess)),
        joining(alice, poetry),
        shelfReserved(ShelfReserved(back, poetry)),
        leaving(alice, chess),
        shelfGivenUp(ShelfGivenUp(back, poetry))
      )
      val state = Interpreter.state(quit)(Quit(alice), history)
      assertTrue(
        state.clubs.keySet == Set(poetry),
        state.shelves.isEmpty,
        executed(quit, Quit(alice), history).condition == Set(belongings(alice), roster(poetry))
      )
  )
