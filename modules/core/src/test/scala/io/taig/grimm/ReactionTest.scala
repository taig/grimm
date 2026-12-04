package io.taig.grimm

import cats.data.NonEmptyList
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Noticing.*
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
    test("what reading raises passes through as it is"):
      val recording = Recording(stored(lend(alice, "1")), reading = Some(boom))
      assertTrue(recording.step(ringing(recording.log)) == Left(boom), recording.log.toList == List("read"))
    ,
    test("what executing raises passes through as it is"):
      val recording = Recording(stored(lend(alice, "1")), ending = Left(boom))
      assertTrue(recording.step(ringing(recording.log)) == Left(boom))
  )
