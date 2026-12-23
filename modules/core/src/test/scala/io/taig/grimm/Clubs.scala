package io.taig.grimm

import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Lockers.Book
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

/** Clubs of the library's members, which own books and reserve a shelf to keep them on: decisions that read in steps,
  * each keyed by what the steps before it found. Just enough to exercise them without the sample.
  *
  * A member names their clubs, and each club its memberships and its shelf, if it has one. A book names its club, if
  * one owns it.
  */
object Clubs:
  val Club = tagType("Club", ClubId.schema)
  val Membership = tagType("Membership", MembershipId.schema)

  final case class ClubJoined(membership: MembershipId, club: ClubId, member: MemberId)
  final case class ClubLeft(membership: MembershipId, club: ClubId, member: MemberId)
  final case class ClubDissolved(club: ClubId)
  final case class BookGiven(book: BookId, club: ClubId)
  final case class BookTakenBack(book: BookId, club: ClubId)
  final case class ShelfReserved(shelf: ShelfId, club: ClubId)
  final case class ShelfGivenUp(shelf: ShelfId, club: ClubId)
  final case class LibraryLeft(member: MemberId)

  /** Joining is founding, too: a club exists once it has a member. */
  val clubJoined = event("ClubJoined")(
    (field("membership", MembershipId.schema) :* field("club", ClubId.schema) :* field("member", memberId))
      .to[ClubJoined]
  ).tags(event => (Membership.of(event.membership), Club.of(event.club), Member.of(event.member)))

  val clubLeft = event("ClubLeft")(
    (field("membership", MembershipId.schema) :* field("club", ClubId.schema) :* field("member", memberId))
      .to[ClubLeft]
  ).tags(event => (Membership.of(event.membership), Club.of(event.club), Member.of(event.member)))

  /** Names only the club, and gives up the shelf it reserved. */
  val clubDissolved =
    event("ClubDissolved")(field("club", ClubId.schema).toRecord.to[ClubDissolved]).tags(event => Club.of(event.club))

  val bookGiven = event("BookGiven")((field("book", bookId) :* field("club", ClubId.schema)).to[BookGiven])
    .tags(event => (Book.of(event.book), Club.of(event.club)))

  val bookTakenBack = event("BookTakenBack")((field("book", bookId) :* field("club", ClubId.schema)).to[BookTakenBack])
    .tags(event => (Book.of(event.book), Club.of(event.club)))

  val shelfReserved =
    event("ShelfReserved")((field("shelf", shelfId) :* field("club", ClubId.schema)).to[ShelfReserved])
      .tags(event => (Shelf.of(event.shelf), Club.of(event.club)))

  val shelfGivenUp = event("ShelfGivenUp")((field("shelf", shelfId) :* field("club", ClubId.schema)).to[ShelfGivenUp])
    .tags(event => (Shelf.of(event.shelf), Club.of(event.club)))

  val libraryLeft =
    event("LibraryLeft")(field("member", memberId).toRecord.to[LibraryLeft]).tags(event => Member.of(event.member))

  val events = Events(
    shelfBuilt,
    borrowed,
    returned,
    clubJoined,
    clubLeft,
    clubDissolved,
    bookGiven,
    bookTakenBack,
    shelfReserved,
    shelfGivenUp,
    libraryLeft
  )

  /** The membership of `member` in `club`, one per pair. */
  def membership(member: MemberId, club: ClubId): MembershipId = MembershipId(s"${member.value} in $club")

  /** `member` joins `club`. */
  def joining(member: MemberId, club: ClubId): Emitted["ClubJoined"] =
    clubJoined(ClubJoined(membership(member, club), club, member))

  /** `member` leaves `club`, which ends the membership that [[joining]] began. */
  def leaving(member: MemberId, club: ClubId): Emitted["ClubLeft"] =
    clubLeft(ClubLeft(membership(member, club), club, member))

  /** The clubs a member is in. */
  final case class Belonging(clubs: Set[ClubId])

  val Belongings = projection("Belongings", by = Member)(Belonging(Set.empty))
    .on(clubJoined)((state, event) => Belonging(state.clubs + event.data.club))
    .on(clubLeft)((state, event) => Belonging(state.clubs - event.data.club))

  /** A club's memberships, and the shelf it reserved last, if any: whether it still has it is for [[Reservations]] to
    * say.
    */
  final case class Roster(memberships: Set[MembershipId], shelf: Option[ShelfId])

  val Rosters = projection("Rosters", by = Club)(Roster(Set.empty, shelf = None))
    .on(clubJoined)((state, event) => state.copy(memberships = state.memberships + event.data.membership))
    .on(clubLeft)((state, event) => state.copy(memberships = state.memberships - event.data.membership))
    .on(shelfReserved)((state, event) => state.copy(shelf = Some(event.data.shelf)))
    .on(shelfGivenUp)((state, _) => state.copy(shelf = None))

  /** Whose membership it is, once it is one. */
  final case class Enrolment(member: Option[MemberId])

  val Enrolments = projection("Enrolments", by = Membership)(Enrolment(member = None))
    .on(clubJoined)((_, event) => Enrolment(Some(event.data.member)))
    .on(clubLeft)((_, _) => Enrolment(member = None))

  /** The club that owns a book, if one does. */
  final case class Ownership(club: Option[ClubId])

  val Owners = projection("Owners", by = Book)(Ownership(club = None))
    .on(bookGiven)((_, event) => Ownership(Some(event.data.club)))
    .on(bookTakenBack)((_, _) => Ownership(club = None))

  /** A club keeps its books on a shelf of its own. A club that is dissolved gives up its shelf by naming only itself.
    */
  val Reservations = unique("Reservations", value = Shelf, holder = Club)
    .claimedBy(shelfReserved)(value = _.shelf, holder = _.club)
    .releasedBy(shelfGivenUp)(value = _.shelf, holder = _.club)
    .releasedBy(clubDissolved)(holder = _.club)
    .rejects("ShelfTaken")

  /** Whether a club was dissolved. */
  val Dissolutions = projection("Dissolutions", by = Club)(false).on(clubDissolved)((_, _) => true)

  /** The club was dissolved, so nobody can join it any more. */
  val ClubGone = rejection("ClubGone")

  /** A member joins a club, or founds it as its first one, unless it was dissolved. */
  val join = command("Join", input = clubJoined.schema)
    .reads(input => (dissolved = Dissolutions.of(input.club)))
    .emits(clubJoined)
    .rejects(ClubGone)
    .decide((input, state, _, _) => Either.cond(!state.dissolved, Accept(List(clubJoined(input)), ()), ClubGone))

  final case class Quit(member: MemberId)

  /** Others are in the club, so it can't be dissolved. */
  val OthersRemain = rejection("OthersRemain", ClubId.schema)

  /** Books are still out from a shelf that a club reserved. */
  val BooksOut = rejection("BooksOut")

  /** A member leaves the library, which dissolves their clubs: only if nobody else is in one, and no book is out from a
    * shelf one reserved. Reads the member, then their clubs, then the shelves of those that have one.
    */
  val quit = command("Quit", input = field("member", memberId).toRecord.to[Quit])
    .reads(input => (member = Belongings.of(input.member)))
    .thenReads(state => (clubs = Rosters.of(state.member.clubs)))
    .thenReads(state => (shelves = Shelves.of(state.clubs.each.shelf)))
    .emits(clubDissolved, libraryLeft)
    .rejects(OthersRemain, BooksOut)
    .decide: (input, state, _, _) =>
      state.clubs.collectFirst { case (club, roster) if roster.memberships.sizeIs > 1 => club } match
        case Some(club)                                       => Left(OthersRemain(club))
        case None if state.shelves.values.exists(_.taken > 0) => Left(BooksOut)
        case None                                             =>
          val dissolved = state.member.clubs.toList.map(club => clubDissolved(ClubDissolved(club)))
          Right(Accept(dissolved :+ libraryLeft(LibraryLeft(input.member)), ()))

  /** What lending a club's book needs: the club that owns it, if any, then that club's shelf, if it reserved one, with
    * the club that has it now, and its memberships, then how many books each of their members has out.
    */
  val Sharing = decisionModel("Sharing", (book = Book))
    .reads(parameters => (book = Owners.of(parameters.book)))
    .thenReads(state => (club = Rosters.of(state.book.club)))
    .thenReads(state =>
      (
        shelf = Shelves.of(state.club.present.shelf),
        holder = Reservations.holder.of(state.club.present.shelf),
        memberships = Enrolments.of(state.club.present.memberships)
      )
    )
    .thenReads(state => (loans = Loans.of(state.memberships.present.each.member)))

  final case class Lend(book: BookId, member: MemberId)

  /** No club owns the book, or the one that does has no shelf to lend it from, or not any longer. */
  val NotShared = rejection("NotShared")

  /** The member isn't in the club that owns the book. */
  val NotInClub = rejection("NotInClub")

  /** The club's members have as many books out as its shelf has places. */
  val LimitReached = rejection("LimitReached", int)

  /** Lends a club's book to one of its members, who may have as many books out together as the club's shelf has places.
    */
  val lend = command("Lend", input = (field("book", bookId) :* field("member", memberId)).to[Lend])
    .reads(Sharing)(input => (book = input.book))
    .emits(borrowed)
    .rejects(NotShared, NotInClub, LimitReached)
    .decide: (input, state, _, _) =>
      for
        shelf <- state.club.flatMap(_.shelf).filter(_ => state.holder.flatten == state.book.club).toRight(NotShared)
        loans <- state.loans.filter(_.contains(input.member)).toRight(NotInClub)
        limit = state.shelf.fold(0)(_.capacity)
        _ <- Either.cond(loans.values.sum < limit, (), LimitReached(limit))
      yield Accept(List(borrowed(Borrowed(input.member, input.book, Location(shelf)))), ())

  /** What a club keeps its books on: its shelf, if it reserved one. */
  val Keeping = decisionModel("Keeping", (club = Club))
    .reads(parameters => (roster = Rosters.of(parameters.club)))
    .thenReads(state => (shelf = Shelves.of(state.roster.shelf)))

  /** What handing a book over needs: the club that owns it, if any, and the clubs of the member it goes to, and then
    * what each of them keeps its books on, by one model nested for something optional and for several.
    */
  val Handing = decisionModel("Handing", (book = Book, member = Member))
    .reads(parameters => (book = Owners.of(parameters.book), member = Belongings.of(parameters.member)))
    .thenReads(state => (from = Keeping((club = state.book.club)), to = Keeping((club = state.member.clubs))))

  final case class HandOver(book: BookId, member: MemberId)

  /** Hands a club's book over to a club of `member` whose shelf has a place free, unless a book is still out from the
    * shelf it leaves.
    */
  val handOver = command("HandOver", input = (field("book", bookId) :* field("member", memberId)).to[HandOver])
    .reads(Handing)(input => (book = input.book, member = input.member))
    .emits(bookTakenBack, bookGiven)
    .rejects(NotShared, BooksOut, ShelfFull)
    .decide: (input, state, _, _) =>
      for
        from <- state.book.club.toRight(NotShared)
        _ <- Either.cond(!state.from.exists(_.shelf.exists(_.taken > 0)), (), BooksOut)
        to <- state.to
          .collectFirst { case (club, keeping) if keeping.shelf.exists(shelf => shelf.taken < shelf.capacity) => club }
          .toRight(ShelfFull)
      yield Accept(List(bookTakenBack(BookTakenBack(input.book, from)), bookGiven(BookGiven(input.book, to))), ())

  val model = EventModel("Clubs")(events, constraints = Reservations, commands = (join, quit, lend, handOver))
