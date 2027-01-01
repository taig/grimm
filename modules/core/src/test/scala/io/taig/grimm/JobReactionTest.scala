package io.taig.grimm

import cats.data.NonEmptyList
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.Noticing.NoMember
import io.taig.grimm.Noticing.automaton
import io.taig.grimm.ReactionTest.Attempt
import io.taig.grimm.ReactionTest.alice
import io.taig.grimm.ReactionTest.boom
import io.taig.grimm.ReactionTest.stored
import io.taig.grimm.ReactionTest.unreactable
import io.taig.grimm.Wishing.*
import zio.test.*

import java.time.Instant
import java.util.UUID
import scala.NamedTuple.AnyNamedTuple
import scala.collection.mutable.ListBuffer

object JobReactionTest extends ZIOSpecDefault:
  val wish: WishId = WishId("1")

  /** Alice's wish for book 1, which is the second event of a history that `joined` opens. */
  val wishes: Emitted[String] = Wishing.wished(Wished(wish, alice, BookId("1"), priority = 1, due = Instant.EPOCH))

  def orders(book: String): Emitted[String] =
    Wishing.ordered(Ordered(UUID(0, 9), WishId(book), alice, BookId(book), number = 7))

  val joins: Emitted[String] = joined(Joined(alice))

  /** The row of Alice's wish, as it is while the wish is open. */
  val standing: Standing = Standing(alice, BookId("1"), priority = 1, due = Instant.EPOCH, open = true)

  val order: Order = Order(wish, alice, BookId("1"), number = 7)
  val denial: Denial = Denial(wish, alice, BookId("1"))

  /** The dependencies of a step, which record into `log` that they were called, over `history`. `answering` is the
    * port's answer and `ending` the command's outcome, accepted with the command's name, its input and its metadata.
    */
  final class Recording(
      history: List[Event[Any, Author]],
      answering: Any => Attempt[Any] = _ => Right(7),
      ending: Attempt[Either[Rejected[String], Unit]] = Right(Right(()))
  ):
    val log: ListBuffer[String] = ListBuffer.empty

    /** The row of Alice's wish at its last event, the second of the history. */
    val taken: Job.Taken[WishId, Standing] = Job.Taken((key = wish, state = standing), Position(2))

    def read(items: NonEmptyList[QueryItem]): Attempt[List[Event[Any, Author]]] =
      log += "read"
      Right(history.filter(event => items.exists(_.matches(event.eventType, event.tags))))

    def answer(request: Any): Attempt[Any] =
      log += "answer"
      answering(request)

    def execute(
        command: String,
        input: Any,
        metadata: Author
    ): Attempt[Either[Rejected[String], (String, Any, Author)]] =
      log += "execute"
      ending.map(_.map(_ => (command, input, metadata)))

    def step(
        job: Job[?, WishId, Standing, ?, ?, ?, ?, ?, Author]
    ): Attempt[Reaction[Any, (String, Any, Author)]] =
      Reaction.step(job, taken)(
        read,
        answer,
        [I] => (command, input: I, metadata) => execute(command.name, input, metadata)
      )

    def givingUp(
        job: Job[?, WishId, Standing, ?, ?, ?, ?, ?, Author]
    ): Attempt[Reaction[Any, (String, Any, Author)]] =
      Reaction.givingUp(job, taken)(
        read,
        [I] => (command, input: I, metadata) => execute(command.name, input, metadata)
      )

  /** Orders a wished book and denies the wish in the end, recording into `log` when it builds its request, its inputs
    * and its metadata, and throwing [[boom]] in the one `failing` names.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  def ordersBooks(log: ListBuffer[String], failing: String = "") =
    def recording[X](function: String)(value: X): X =
      log += function
      if failing == function then throw boom else value
    job("OrdersBooks")
      .takes(OpenWishes.byUrgency)(true)
      .reads(row => (orders = Orders.of(row.state.member)))
      .calls(Supplier)((row, _) => recording("request")(Some(row.state.book)))
      .issues(ordering): (row, _, number) =>
        recording("input")(Some(Order(row.key, row.state.member, row.state.book, number)))
      .drops(AlreadyOrdered)
      .givesUp(attempts = 2)(denying): (row, _) =>
        recording("last input")(Denial(row.key, row.state.member, row.state.book))
      .metadata(_ => recording("metadata")(automaton))

  /** Denies every wish at once, calling no port. */
  val denyWishes = job("DenyWishes")
    .takes(OpenWishes.byUrgency)(true)
    .issues(denying): (row, _, _) =>
      Option.when(row.state.priority > 0)(Denial(row.key, row.state.member, row.state.book))
    .givesUp(attempts = 1)(denying)((row, _) => Denial(row.key, row.state.member, row.state.book))
    .metadata(_ => automaton)

  /** Histories of Alice's wish: she joined or didn't, and up to three books were ordered for her, the one she wishes
    * for among them or not.
    */
  val histories: List[List[Event[Any, Author]]] = List(
    stored(wishes),
    stored(joins, wishes),
    stored(joins, orders("1"), wishes),
    stored(joins, wishes, orders("2"), orders("3"), orders("4"))
  )

  /** Every reaction that `job` leads to for no row and for the row of each of [[histories]], its port answering with a
    * number, with zero or not at all, and its commands decided over the history: the ones of an attempt and the ones of
    * giving up, each with whether the job reaches it.
    */
  def law[E <: String, Sup <: AnyNamedTuple, L <: String, LS <: AnyNamedTuple](
      job: Job[?, WishId, Standing, ?, E, Sup, L, LS, Author],
      supplied: Sup,
      lastSupplied: LS
  ): List[(Attempt[Reaction[Any, List[String]]], Either[String, Unit])] =
    for
      history <- histories
      taken = Job.Taken((key = wish, state = standing), history.last.position)
      reaction <- {
        def read(items: NonEmptyList[QueryItem]): Attempt[List[Event[Any, Author]]] =
          Right(history.filter(event => items.exists(_.matches(event.eventType, event.tags))))
        def decided[I, X <: String, Supplied <: AnyNamedTuple](
            command: Command[?, I, ?, ?, X, ?, Supplied, Author],
            input: I,
            metadata: Author,
            supplied: Supplied
        ): Attempt[Either[Rejected[String], List[String]]] =
          Right(Interpreter.decide(model)(command)(input, supplied, metadata, history) match
            case Right(accept)   => Right(accept.events.map(_.eventType.name))
            case Left(rejection) => Left(rejection))
        val attempts = List[Any => Attempt[Any]](_ => Right(7), _ => Right(0), _ => Left(boom)).map: answering =>
          Reaction.step(job, taken)(
            read,
            answering,
            [I] => (command, input: I, metadata) => decided(command, input, metadata, supplied)
          ) -> Reaction.reaches(model, job)
        val last = Reaction.givingUp(job, taken)(
          read,
          [I] => (command, input: I, metadata) => decided(command, input, metadata, lastSupplied)
        ) -> Reaction.reachesGivingUp(model, job)
        last :: attempts
      }
    yield
      val (reacted, reaches) = reaction
      reacted -> reacted.fold(cause => Left(cause.toString), reaction => reaches(reaction.ending(identity)))

  override val spec: Spec[TestEnvironment, Any] = suite("JobReactionTest")(
    test(
      "an attempt reads the state, builds the request, calls the port, builds the input and metadata, then executes"
    ):
      val recording = Recording(stored(joins, wishes))
      assertTrue(
        recording.step(ordersBooks(recording.log)) ==
          Right(Reaction.Issued(Some(BookId("1")), ("Order", order, automaton))),
        recording.log.toList == List("read", "request", "answer", "input", "metadata", "execute")
      )
    ,
    test("giving up reads the state again and issues the last command, and never calls the port"):
      val recording = Recording(stored(joins, wishes))
      assertTrue(
        recording.givingUp(ordersBooks(recording.log)) ==
          Right(Reaction.Issued(None, ("Deny", denial, automaton))),
        recording.log.toList == List("read", "last input", "metadata", "execute")
      )
    ,
    test("a job that calls no port issues its command with no request"):
      val recording = Recording(stored(joins, wishes))
      assertTrue(
        recording.step(denyWishes) == Right(Reaction.Issued(None, ("Deny", denial, automaton))),
        recording.log.toList == List("execute")
      )
    ,
    test("a job reads by the key and the state of its row, and skips it before its call or after it"):
      val full = Recording(stored(joins, wishes, orders("2"), orders("3"), orders("4")))
      val missing = Recording(stored(joins, wishes), answering = _ => Right(0))
      assertTrue(
        full.step(orderBooks) == Right(Reaction.Skipped(None)),
        full.log.toList == List("read"),
        missing.step(orderBooks) == Right(Reaction.Skipped(Some(BookId("1")))),
        missing.log.toList == List("read", "answer")
      )
    ,
    test("a port that raises or throws is unanswered, with the request and the cause, and nothing is executed"):
      @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
      val answers = List[Any => Attempt[Any]](_ => Left(boom), _ => throw boom)
      val recordings = answers.map(answering => Recording(stored(joins, wishes), answering))
      assertTrue(
        recordings.map(_.step(orderBooks)).forall(_ == Right(Reaction.Unanswered(BookId("1"), boom))),
        recordings.forall(_.log.toList == List("read", "answer"))
      )
    ,
    test("a rejection the job lists is dropped, whichever command ends in it, and one it doesn't list is undropped"):
      val dropping = Recording(stored(joins, wishes), ending = Right(Left(AlreadyOrdered)))
      val undropping = Recording(stored(wishes), ending = Right(Left(NoMember(alice))))
      assertTrue(
        dropping.step(orderBooks) == Right(Reaction.Dropped(Some(BookId("1")), AlreadyOrdered)),
        dropping.givingUp(orderBooks) == Right(Reaction.Dropped(None, AlreadyOrdered)),
        undropping.step(orderBooks) == Right(Reaction.Undropped(Some(BookId("1")), NoMember(alice))),
        undropping.givingUp(orderBooks) == Right(Reaction.Undropped(None, NoMember(alice)))
      )
    ,
    test("what the job's functions throw is unreactable at the position of the last event in its row"):
      def failing(function: String) =
        val recording = Recording(stored(joins, wishes))
        val job = ordersBooks(recording.log, function)
        (if function == "last input" then recording.givingUp(job) else recording.step(job), recording.log.toList)
      val (request, requested) = failing("request")
      val (input, inputs) = failing("input")
      val (last, lasts) = failing("last input")
      val (metadata, metadatas) = failing("metadata")
      assertTrue(
        List(request, input, last, metadata).forall(unreactable(_, "OrdersBooks", position = 2)),
        requested == List("read", "request"),
        inputs == List("read", "request", "answer", "input"),
        lasts == List("read", "last input"),
        metadatas == List("read", "request", "answer", "input", "metadata")
      )
    ,
    test("every reaction of an attempt and of giving up is one the job reaches, and the jobs lead to each but a call"):
      val supplied = (id = UUID(0, 99))
      val lastSupplied = (id = UUID(0, 98), now = Instant.EPOCH)
      val outcomes = law(orderBooks, supplied, lastSupplied) ++ law(denyWishes, lastSupplied, lastSupplied)
      val reactions = outcomes.flatMap(_._1.toOption)
      assertTrue(
        outcomes.forall((reaction, verdict) => reaction.isRight && verdict == Right(())),
        // Skipped, Unanswered, Issued, Dropped and Undropped, in the enum's order, and never Called. A job that took no
        // row is idle without a step
        reactions.map(_.ordinal).toSet == Set(1, 3, 4, 5, 6),
        Reaction.reaches(model, orderBooks)(Reaction.Ending.Idle) == Right(()),
        Reaction.reachesGivingUp(model, orderBooks)(Reaction.Ending.Idle) == Right(()),
        reactions.contains(Reaction.Issued(Some(BookId("1")), List("Ordered"))),
        reactions.contains(Reaction.Issued(None, List("Denied")))
      )
    ,
    test("a job never only calls its port, and makes a request only if it calls one"):
      assertTrue(
        Reaction.reaches(model, orderBooks)(Reaction.Ending.Called) ==
          Left("OrderBooks issues Order after it calls its port"),
        Reaction.reaches(model, denyWishes)(Reaction.Ending.Called) ==
          Left("DenyWishes calls no port, so it makes no request"),
        Reaction.reaches(model, denyWishes)(Reaction.Ending.Unanswered) ==
          Left("DenyWishes calls no port, so it makes no request"),
        Reaction.reaches(model, orderBooks)(Reaction.Ending.Issued(requested = false, emitted = Nil)) ==
          Left("OrderBooks calls Supplier before it issues its command")
      )
    ,
    test("an attempt reaches the events and the rejections of its first command only"):
      assertTrue(
        Reaction.reaches(model, orderBooks)(Reaction.Ending.Issued(requested = true, emitted = List("Denied"))) ==
          Left("Order doesn't emit Denied"),
        Reaction.reaches(model, orderBooks)(Reaction.Ending.Dropped(requested = true, rejection = "NoMember")) ==
          Left("OrderBooks doesn't drop NoMember"),
        Reaction.reaches(model, orderBooks)(
          Reaction.Ending.Undropped(requested = true, rejection = "AlreadyOrdered")
        ) ==
          Left("OrderBooks drops AlreadyOrdered, so it never fails on it"),
        Reaction.reaches(model, orderBooks)(Reaction.Ending.Undropped(requested = true, rejection = "LongAgo")) ==
          Left("Order has no rejection LongAgo")
      )
    ,
    test("giving up reaches only what the last command ends in, without a request, and never a skip"):
      assertTrue(
        Reaction.reachesGivingUp(model, orderBooks)(Reaction.Ending.Issued(requested = true, emitted = Nil)) ==
          Left("OrderBooks gives a row up without calling a port"),
        Reaction.reachesGivingUp(model, orderBooks)(Reaction.Ending.Unanswered) ==
          Left("OrderBooks gives a row up without calling a port"),
        Reaction.reachesGivingUp(model, orderBooks)(Reaction.Ending.Called) ==
          Left("OrderBooks gives a row up without calling a port"),
        Reaction.reachesGivingUp(model, orderBooks)(Reaction.Ending.Skipped(requested = false)) ==
          Left("OrderBooks gives a row up with Deny, so it never skips it"),
        Reaction.reachesGivingUp(model, orderBooks)(
          Reaction.Ending.Issued(requested = false, emitted = List("Ordered"))
        ) == Left("Deny doesn't emit Ordered"),
        Reaction.reachesGivingUp(model, orderBooks)(
          Reaction.Ending.Dropped(requested = false, rejection = "AlreadyOrdered")
        ) == Right(()),
        Reaction.reachesGivingUp(model, remindMembers)(
          Reaction.Ending.Undropped(requested = false, rejection = "LongAgo")
        ) == Left("RemindMembers drops LongAgo, so it never fails on it")
      )
    ,
    test("a job drops only what the command it issued can end in"):
      // Drops what only its first command rejects
      val deny = job("RemindWishers")
        .takes(OpenWishes.byUrgency)(true)
        .issues(reminding)((row, _, _) => Some(Reminder(row.state.member, row.state.due)))
        .drops(LongAgo)
        .givesUp(attempts = 1)(denying)((row, _) => Denial(row.key, row.state.member, row.state.book))
        .metadata(_ => automaton)
      val dropped = Reaction.Ending.Dropped(requested = false, rejection = "LongAgo")
      assertTrue(
        Reaction.reaches(model, deny)(dropped) == Right(()),
        Reaction.reachesGivingUp(model, deny)(dropped) == Left("Deny has no rejection LongAgo")
      )
  )
