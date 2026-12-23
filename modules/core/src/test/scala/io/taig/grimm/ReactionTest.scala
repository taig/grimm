package io.taig.grimm

import cats.data.NonEmptyList
import io.taig.grimm.Announcing.{events as _, model as _, *}
import io.taig.grimm.Clubs.{events as _, model as _, *}
import io.taig.grimm.Fixture.{events as _, *, given}
import io.taig.grimm.Noticing.*
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.StepsTest.chess
import io.taig.grimm.StepsTest.joining
import io.taig.grimm.StepsTest.leaving
import io.taig.grimm.StepsTest.poetry
import zio.test.*

import java.time.Instant
import java.util.UUID
import scala.collection.mutable.ListBuffer

object ReactionTest extends ZIOSpecDefault:
  type Attempt[A] = Either[Throwable, A]

  val alice: MemberId = MemberId("alice")
  val bob: MemberId = MemberId("bob")
  val front: ShelfId = ShelfId("front")
  val librarian: Author = Author(member = Some(MemberId("librarian")))

  /** `emitted` as a store hands it back: at a position after the ones before it, recorded by the librarian. */
  def stored(emitted: Emitted[String]*): List[Event[Any, Author]] = emitted.toList.zipWithIndex.map: (event, index) =>
    Event(
      id = new UUID(0, index.toLong),
      eventType = event.eventType.name,
      data = event.data,
      tags = event.tags,
      position = Position(index.toLong + 1),
      recorded = Instant.EPOCH,
      metadata = librarian
    )

  def lend(member: MemberId, book: String): Emitted[String] = borrowed(Borrowed(member, BookId(book), Location(front)))

  /** `member` introduces themself, with the phone number they give, if any. */
  def introducing(member: MemberId, phone: Option[String]): Emitted[String] =
    introduced(Introduced(member, Profile(Revealed(member, member.value), phone.map(Revealed(member, _)))))

  /** The card for the membership that [[StepsTest.joining]] begins. */
  def cardFor(member: MemberId, club: ClubId): Emitted[String] =
    cardPrinted(CardPrinted(MembershipId(s"${member.value} in $club")))

  /** Raised or thrown where a test makes something fail. */
  val boom: RuntimeException = RuntimeException("boom")

  /** The three dependencies of a step, which record into `log` that they were called, over `history`, the trigger last.
    * `reading` is what reading raises, if anything, `answering` is the port's answer and `ending` the command's
    * outcome, accepted with the command's name, its input and its metadata.
    */
  final class Recording(
      history: List[Event[Any, Author]],
      reading: Option[Throwable] = None,
      answering: Any => Attempt[Any] = _ => Right(()),
      ending: Attempt[Either[Rejected[String] | Conflict, Unit]] = Right(Right(()))
  ):
    val log: ListBuffer[String] = ListBuffer.empty

    def trigger: Event[Any, Author] = history.last

    def read(items: NonEmptyList[QueryItem]): Attempt[List[Event[Any, Author]]] =
      log += "read"
      reading.toLeft(history.filter(event => items.exists(_.matches(event.eventType, event.tags))))

    def answer(request: Any): Attempt[Any] =
      log += "answer"
      answering(request)

    def execute(
        command: Command[?, ?, ?, ?, ?, ?, ?, Author],
        input: Any,
        metadata: Author
    ): Attempt[Either[Rejected[String] | Conflict, (String, Any, Author)]] =
      log += "execute"
      ending.map(_.map(_ => (command.name, input, metadata)))

    def step[A, S, I, E <: String, Sup <: NamedTuple.AnyNamedTuple](
        automation: Automation[?, ?, A, S, ?, I, E, Sup, Author]
    ): Attempt[Reaction[Any, (String, Any, Author)]] =
      Reaction.step(automation, trigger)(read, answer, execute)

  /** Rings the bell for a book lent, then notices the borrower of it unless `notices` is false, recording into `log`
    * when it builds its request, its input and its metadata, and throwing [[boom]] in the one `failing` names.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  def ringing(log: ListBuffer[String], notices: Boolean = true, failing: String = "") = automation("Ringing")
    .triggeredBy(borrowed)
    .reads(event => (notices = Notices.of(event.member)))
    .calls(Bell): (event, _) =>
      log += "request"
      if failing == "request" then throw boom
      Some(event.data.book)
    .issues(noticing): (event, _, _) =>
      log += "input"
      if failing == "input" then throw boom
      Option.when(notices)(Notice(event.data.member, event.data.book))
    .drops(AlreadyNoticed)
    .metadata: _ =>
      log += "metadata"
      if failing == "metadata" then throw boom
      automaton

  /** How many books a member has out, which throws [[boom]] as it folds a loan. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  val Broken = projection("Broken", by = Member)(0).on(borrowed)((_, _) => throw boom)

  /** Rings the bell for a book lent, reading a decision model whose fold throws. */
  val breaking = automation("Breaking")
    .triggeredBy(borrowed)
    .reads(event => (loans = Broken.of(event.member)))
    .calls(Bell)((event, _) => Some(event.data.book))

  /** Histories that end in an event triggering the fixture's automations, or not: a book lent to a member who didn't
    * join, who joined, who has another book out, who has it out and was noticed of it, and a rare gift to a shelf built
    * or not, and one that isn't rare.
    */
  val histories: List[List[Event[Any, Author]]] = List(
    stored(lend(alice, "1")),
    stored(lend(alice, "1"), lend(alice, "2")),
    stored(joined(Joined(alice)), lend(alice, "1")),
    stored(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2")),
    stored(joined(Joined(alice)), noticed(Noticed(UUID(0, 9), alice, BookId("2"))), lend(alice, "1"), lend(alice, "2")),
    stored(donated(Donated(BookId("1"), front, donors = Set(alice), rare = true))),
    stored(shelfBuilt(ShelfBuilt(front, capacity = 1)), donated(Donated(BookId("1"), front, Set(bob), rare = true))),
    stored(shelfBuilt(ShelfBuilt(front, capacity = 1)), donated(Donated(BookId("1"), front, Set(bob), rare = false)))
  )

  /** Every reaction a step of `automation` returns over each of [[histories]], its port answering or raising, and its
    * command decided with `supplied` over the history or ending in a conflict, each with whether [[Reaction.reaches]]
    * accepts its ending.
    */
  def law[A, S, I, E <: String, Sup <: NamedTuple.AnyNamedTuple](
      model: EventModel[?, ?, ?, ?, ?, ?, Author],
      automation: Automation[?, ?, A, S, ?, I, E, Sup, Author],
      supplied: Sup
  ): List[(Attempt[Reaction[Any, List[Emitted[E]]]], Either[String, Unit])] =
    for
      history <- histories
      answering <- List[Any => Attempt[Any]](_ => Right(()), _ => Left(boom))
      conflicting <- List(false, true)
    yield
      def read(items: NonEmptyList[QueryItem]): Attempt[List[Event[Any, Author]]] =
        Right(history.filter(event => items.exists(_.matches(event.eventType, event.tags))))
      def execute(
          command: Command[?, I, ?, ?, E, ?, Sup, Author],
          input: I,
          metadata: Author
      ): Attempt[Either[Rejected[String] | Conflict, List[Emitted[E]]]] =
        if conflicting then Right(Left(Conflict(attempts = 3)))
        else
          Right(Interpreter.decide(model)(command)(input, supplied, metadata, history) match
            case Right(accept)   => Right(accept.events)
            case Left(rejection) => Left(rejection))
      val reaction = Reaction.step(automation, history.last)(read, answering, execute)
      val verdict = reaction.fold(
        cause => Left(cause.toString),
        reaction => Reaction.reaches(model, automation)(reaction.ending(_.map(_.eventType.name)))
      )
      reaction -> verdict

  /** Whether `reaction` raised [[Unreactable]] for `automation` at `position`, caused by [[boom]]. */
  def unreactable(reaction: Attempt[Reaction[Any, ?]], automation: String, position: Long): Boolean =
    reaction match
      case Left(unreactable: Unreactable) =>
        unreactable == Unreactable(automation, Position(position))(boom) && (unreactable.cause eq boom)
      case _ => false

  override def spec: Spec[TestEnvironment, Any] = suite("ReactionTest")(
    test("an event without a bare tag that narrows the trigger is idle and calls nothing"):
      val recording = Recording(stored(donated(Donated(BookId("1"), front, donors = Set(alice), rare = false))))
      assertTrue(recording.step(noticeRareGifts) == Right(Reaction.Idle), recording.log.isEmpty)
    ,
    test("the step reads the state, builds the request, calls the port, builds the input and metadata, then executes"):
      val recording = Recording(stored(joined(Joined(alice)), lend(alice, "1")))
      assertTrue(
        recording.step(ringing(recording.log)) ==
          Right(Reaction.Issued(Some(BookId("1")), ("Notice", Notice(alice, BookId("1")), automaton))),
        recording.log.toList == List("read", "request", "answer", "input", "metadata", "execute")
      )
    ,
    test("an automation that calls no port issues its command with no request"):
      val recording = Recording(stored(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2")))
      assertTrue(
        recording.step(noticeLoans) ==
          Right(Reaction.Issued(None, ("Notice", Notice(alice, BookId("2")), automaton))),
        recording.log.toList == List("read", "execute")
      )
    ,
    test("an automation that issues no command is called with its request"):
      val recording = Recording(stored(lend(alice, "1")))
      assertTrue(
        recording.step(ringLoans) == Right(Reaction.Called(BookId("1"))),
        recording.log.toList == List("answer")
      )
    ,
    test("a skip before the call calls neither the port nor the command"):
      val recording = Recording(stored(noticed(Noticed(UUID(0, 9), alice, BookId("1"))), lend(alice, "1")))
      assertTrue(recording.step(ringUnnoticed) == Right(Reaction.Skipped(None)), recording.log.toList == List("read"))
    ,
    test("a skip after the call holds the request and doesn't execute"):
      val recording = Recording(stored(lend(alice, "1")))
      assertTrue(
        recording.step(ringing(recording.log, notices = false)) == Right(Reaction.Skipped(Some(BookId("1")))),
        recording.log.toList == List("read", "request", "answer", "input")
      )
    ,
    test("a skip of an automation that calls no port has no request"):
      val recording = Recording(stored(joined(Joined(alice)), lend(alice, "1")))
      assertTrue(recording.step(noticeLoans) == Right(Reaction.Skipped(None)), recording.log.toList == List("read"))
    ,
    test("a port that raises is unanswered, with the request and the cause, and nothing is executed"):
      val recording = Recording(stored(lend(alice, "1")), answering = _ => Left(boom))
      assertTrue(
        recording.step(ringing(recording.log)) == Right(Reaction.Unanswered(BookId("1"), boom)),
        recording.log.toList == List("read", "request", "answer"),
        Reaction.Unanswered(BookId("1"), boom).stops
      )
    ,
    test("a port that throws before it gets to raise is unanswered as well, and nothing is executed"):
      @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
      val recording = Recording(stored(lend(alice, "1")), answering = _ => throw boom)
      assertTrue(
        recording.step(ringing(recording.log)) == Right(Reaction.Unanswered(BookId("1"), boom)),
        recording.log.toList == List("read", "request", "answer")
      )
    ,
    test("a rejection the automation lists is dropped, with the request, and one it doesn't list is undropped"):
      val dropping = Recording(stored(lend(alice, "1")), ending = Right(Left(AlreadyNoticed)))
      val undropping = Recording(stored(lend(alice, "1")), ending = Right(Left(NoMember(alice))))
      val dropped = dropping.step(ringing(dropping.log))
      val undropped = undropping.step(ringing(undropping.log))
      assertTrue(
        dropped == Right(Reaction.Dropped(Some(BookId("1")), AlreadyNoticed)),
        undropped == Right(Reaction.Undropped(Some(BookId("1")), NoMember(alice))),
        dropped.exists(!_.stops),
        undropped.exists(_.stops)
      )
    ,
    test("a conflict is dropped by an automation that lists it, and undropped by one that doesn't"):
      val history = stored(joined(Joined(alice)), lend(alice, "1"), lend(alice, "2"))
      val dropping = Recording(history, ending = Right(Left(Conflict(attempts = 3))))
      val undropping = Recording(history, ending = Right(Left(Conflict(attempts = 3))))
      assertTrue(
        dropping.step(noticeLoans) == Right(Reaction.Dropped(None, Conflict(attempts = 3))),
        undropping.step(ringing(undropping.log)) ==
          Right(Reaction.Undropped(Some(BookId("2")), Conflict(attempts = 3)))
      )
    ,
    test("what the request, the input or the metadata throws is unreactable at the event's position"):
      def failing(function: String) =
        val recording = Recording(stored(joined(Joined(alice)), lend(alice, "1")))
        recording.step(ringing(recording.log, failing = function)) -> recording.log.toList
      val (request, requested) = failing("request")
      val (input, inputs) = failing("input")
      val (metadata, metadatas) = failing("metadata")
      assertTrue(
        unreactable(request, "Ringing", position = 2),
        requested == List("read", "request"),
        unreactable(input, "Ringing", position = 2),
        inputs == List("read", "request", "answer", "input"),
        unreactable(metadata, "Ringing", position = 2),
        metadatas == List("read", "request", "answer", "input", "metadata")
      )
    ,
    test("what the decision model's fold throws is unreactable at the event's position, and nothing is called"):
      val recording = Recording(stored(joined(Joined(alice)), lend(alice, "1")))
      assertTrue(unreactable(recording.step(breaking), "Breaking", position = 2), recording.log.toList == List("read"))
    ,
    test("an automation reads in steps before it builds its request, each by what the steps before it found"):
      val recording = Recording(
        stored(
          introducing(alice, Some("1")),
          introducing(bob, Some("2")),
          joining(alice, chess),
          joining(bob, chess),
          cardFor(alice, chess)
        )
      )
      assertTrue(
        recording.step(announceCard) == Right(Reaction.Called(Call(List("1"), "alice in chess"))),
        recording.log.toList == List("read", "read", "answer")
      )
    ,
    test("what an automation reaches through something optional is optional in its state, and absent isn't read"):
      val phones = ListBuffer.empty[Option[Option[Personal[MemberId, String]]]]
      val watching = automation("Watching")
        .triggeredBy(cardPrinted)
        .reads(event => (membership = Enrolments.of(event.membership)))
        .thenReads(state => (phone = Phones.of(state.membership.member)))
        .calls(Telephone): (_, state) =>
          phones += state.phone
          None
      def reads(history: Emitted[String]*): List[String] =
        val recording = Recording(stored((history :+ cardFor(alice, chess))*))
        val _ = recording.step(watching)
        recording.log.toList
      val reachable = reads(introducing(alice, Some("1")), joining(alice, chess))
      val silent = reads(introducing(alice, phone = None), joining(alice, chess))
      val left = reads(introducing(alice, Some("1")), joining(alice, chess), leaving(alice, chess))
      assertTrue(
        phones.toList == List(Some(Some(Revealed(alice, "1"))), Some(None), None),
        reachable == List("read", "read"),
        silent == List("read", "read"),
        // The membership that ended names no member, so there is nothing to read by
        left == List("read")
      )
    ,
    test("an automation reads by each of several, and leaves out what is absent among them"):
      val carol = MemberId("carol")
      val dave = MemberId("dave")
      val gift = bookGiven(BookGiven(BookId("1"), chess))
      val recording = Recording(
        stored(
          introducing(alice, Some("1")),
          introducing(bob, Some("2")),
          introducing(carol, Some("3")),
          introducing(dave, phone = None),
          joining(alice, chess),
          joining(bob, chess),
          joining(carol, poetry),
          joining(dave, chess),
          gift
        )
      )
      val deserted = Recording(stored(introducing(alice, Some("1")), joining(alice, poetry), gift))
      assertTrue(
        recording.step(announceBook) == Right(Reaction.Called(Call(List("1", "2"), about = "1"))),
        recording.log.toList == List("read", "read", "read", "answer"),
        deserted.step(announceBook) == Right(Reaction.Skipped(None)),
        deserted.log.toList == List("read")
      )
    ,
    test("an automation that reads a named model reads all of the model's steps, before it issues its command"):
      val owned = List(joining(alice, chess), bookGiven(BookGiven(BookId("1"), chess)))
      val stranger = Recording(stored((owned :+ lend(bob, "1"))*))
      val member = Recording(stored((owned :+ lend(alice, "1"))*))
      val unowned = Recording(stored((owned :+ lend(bob, "2"))*))
      assertTrue(
        stranger.step(noticeStrangers) ==
          Right(Reaction.Issued(None, ("Notice", Notice(bob, BookId("1")), automaton))),
        // The book's club, the club's roster, its memberships, and the loans of each of their members
        stranger.log.toList == List("read", "read", "read", "read", "execute"),
        member.step(noticeStrangers) == Right(Reaction.Skipped(None)),
        unowned.step(noticeStrangers) == Right(Reaction.Skipped(None)),
        unowned.log.toList == List("read")
      )
    ,
    test("what a fold in a later step throws is unreactable at the event's position, and nothing is called"):
      val history = List(joining(alice, chess), introducing(alice, Some("1")))
      val recording = Recording(stored((history :+ cardFor(alice, chess))*))
      // Throws only once it reads whom the first step found
      val nobody = Recording(stored((history :+ cardFor(bob, chess))*))
      assertTrue(
        recording.step(announceSmudged) match
          case Left(unreactable @ Unreactable(automation, position)) =>
            automation == "AnnounceSmudged" && position == Position(3) &&
            unreactable.cause.getMessage == "The phone number is smudged"
          case _ => false
        ,
        recording.log.toList == List("read", "read"),
        nobody.step(announceSmudged) == Right(Reaction.Skipped(None))
      )
    ,
    test("what reading raises passes through as it is"):
      val recording = Recording(stored(lend(alice, "1")), reading = Some(boom))
      assertTrue(recording.step(ringing(recording.log)) == Left(boom), recording.log.toList == List("read"))
    ,
    test("what executing raises passes through as it is"):
      val recording = Recording(stored(lend(alice, "1")), ending = Left(boom))
      assertTrue(recording.step(ringing(recording.log)) == Left(boom))
    ,
    test("every reaction the step returns is one the automation reaches, and the fixture leads to each kind of them"):
      val supplied = (id = UUID(0, 99), now = Instant.EPOCH)
      val log = ListBuffer.empty[String]
      val outcomes =
        law(model, noticeLoans, supplied) ++ law(model, noticeRareGifts, supplied) ++
          law(bells, ringLoans, NamedTuple.Empty) ++ law(bells, ringUnnoticed, supplied) ++
          law(bells, ringing(log), supplied) ++ law(bells, ringing(log, notices = false), supplied)
      val reactions = outcomes.flatMap(_._1.toOption)
      assertTrue(
        outcomes.forall((reaction, verdict) => reaction.isRight && verdict == Right(())),
        // Idle, Skipped, Called, Unanswered, Issued, Dropped and Undropped, in the enum's order
        reactions.map(_.ordinal).toSet == Set(0, 1, 2, 3, 4, 5, 6),
        reactions.exists:
          case Reaction.Issued(_, emitted) => emitted.nonEmpty
          case _                           => false
        ,
        reactions.exists:
          case Reaction.Undropped(_, _: Rejected[?]) => true
          case _                                     => false
      )
    ,
    test("an automation reaches no request unless it calls a port, and always one if it calls it before issuing"):
      assertTrue(
        Reaction.reaches(model, noticeLoans)(Reaction.Ending.Skipped(requested = true)) ==
          Left("NoticeLoans calls no port, so it makes no request"),
        Reaction.reaches(bells, ringUnnoticed)(Reaction.Ending.Issued(requested = false, emitted = Nil)) ==
          Left("RingUnnoticed calls Bell before it issues its command"),
        Reaction.reaches(bells, ringUnnoticed)(Reaction.Ending.Skipped(requested = false)) == Right(()),
        Reaction.reaches(bells, ringLoans)(Reaction.Ending.Called) == Right(()),
        Reaction.reaches(model, noticeLoans)(Reaction.Ending.Unanswered) ==
          Left("NoticeLoans calls no port, so it makes no request")
      )
    ,
    test("an automation reaches a command's ending only if it issues one, and what it issues after its call"):
      assertTrue(
        Reaction.reaches(bells, ringLoans)(Reaction.Ending.Issued(requested = true, emitted = Nil)) ==
          Left("RingLoans issues no command"),
        Reaction.reaches(bells, ringLoans)(Reaction.Ending.Dropped(requested = true, outcome = "AlreadyNoticed")) ==
          Left("RingLoans issues no command"),
        Reaction.reaches(bells, ringLoans)(Reaction.Ending.Skipped(requested = true)) ==
          Left("RingLoans issues no command, so it skips only before it calls its port"),
        Reaction.reaches(bells, ringUnnoticed)(Reaction.Ending.Called) ==
          Left("RingUnnoticed issues Notice after it calls its port")
      )
    ,
    test("an automation reaches only events its command emits"):
      assertTrue(
        Reaction.reaches(model, noticeLoans)(Reaction.Ending.Issued(requested = false, emitted = List("Joined"))) ==
          Left("Notice doesn't emit Joined"),
        Reaction.reaches(model, noticeLoans)(Reaction.Ending.Issued(requested = false, emitted = List("Noticed"))) ==
          Right(())
      )
    ,
    test("an automation drops only what it drops, and stops only at its command's rejections it doesn't drop"):
      assertTrue(
        Reaction.reaches(model, noticeLoans)(Reaction.Ending.Dropped(requested = false, outcome = "NoMember")) ==
          Left("NoticeLoans doesn't drop NoMember"),
        Reaction.reaches(model, noticeLoans)(Reaction.Ending.Dropped(requested = false, outcome = "Conflict")) ==
          Right(()),
        Reaction.reaches(model, noticeLoans)(
          Reaction.Ending.Undropped(requested = false, outcome = "AlreadyNoticed")
        ) ==
          Left("NoticeLoans drops AlreadyNoticed, so it never stops at it"),
        Reaction.reaches(model, noticeLoans)(Reaction.Ending.Undropped(requested = false, outcome = "Lost")) ==
          Left("Notice has no rejection Lost"),
        Reaction.reaches(model, noticeLoans)(Reaction.Ending.Undropped(requested = false, outcome = "NoMember")) ==
          Right(()),
        Reaction.reaches(model, noticeRareGifts)(Reaction.Ending.Undropped(requested = false, outcome = "Conflict")) ==
          Right(())
      )
    ,
    test("an automation stops at the rejection of a constraint guarding its command only in a model that registers it"):
      // Takes a freed locker back for the member who freed it, which the locker's occupancy may refuse
      val retaking = automation("Retaking")
        .triggeredBy(Lockers.lockerFreed)
        .issues(Lockers.take)((event, _, _) => Some(Lockers.Take(event.data.locker, event.data.member)))
        .metadata(_.metadata)
      val unregistered = EventModel("Lockers")(Lockers.events, commands = Lockers.take)
      val occupied = Reaction.Ending.Undropped(requested = false, outcome = "LockerOccupied")
      assertTrue(
        Reaction.reaches(Lockers.model, retaking)(occupied) == Right(()),
        Reaction.reaches(unregistered, retaking)(occupied) == Left("Take has no rejection LockerOccupied")
      )
  )
