package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream
import io.taig.grimm.Accept
import io.taig.grimm.Async
import io.taig.grimm.Emitted
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Metadata
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.ReadModel
import io.taig.grimm.Tag
import io.taig.grimm.automation
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Commits
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Encryption
import io.taig.grimm.store.ErasureRunner
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Import
import io.taig.grimm.store.Imported
import io.taig.grimm.store.KeyStore
import io.taig.grimm.store.NewEvent
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Runners
import io.taig.grimm.store.Signal
import io.taig.grimm.store.Store
import io.taig.grimm.store.Tagging
import io.taig.grimm.store.TenureNumber
import io.taig.grimm.store.Tenured
import io.taig.grimm.subject
import io.taig.grimm.tagType
import io.taig.grimm.unique
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*
import io.taig.validation.std
import zio.Exit
import zio.Promise
import zio.Ref
import zio.Schedule
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The part of the conformance suite about application versions: those that agree on what a store holds share it, and
  * one that doesn't takes it over from the one before, which writes nothing anymore (ADR 0056).
  */
object Takeovers:
  import Conformance.accepted

  /** A loan of a book: the `note` is what the member said about it. */
  final case class Lent(book: String, member: String, note: Personal[String, String])

  final case class Thanked(member: String)

  final case class Forgotten(member: String)

  /** Who recorded an event. */
  given Metadata[String] = metadata(string)

  val Book = tagType("Book", string)
  val Member = subject("Member", string)

  val lending: Json.Record[Lent] =
    (field("book", string) :* field("member", string) :* field("note", personal(Member, string))).to[Lent]

  val lent = event("Lent")(lending).tags(event => (Book.of(event.book), Member.of(event.member)))

  val thanked =
    event("Thanked")(field("member", string).toRecord.to[Thanked]).tags(event => Member.of(event.member))

  val forgetting: Json.Record[Forgotten] = field("member", string).toRecord.to[Forgotten]

  /** Erases the member. */
  val forgotten = event("Forgotten")(forgetting).tags(event => Member.of(event.member)).erases(Member)

  val events = Events(lent, thanked, forgotten)

  /** How often a book was lent. */
  val Lendings = projection("Lendings", by = Book)(0).on(lent)((count, _) => count + 1)

  /** The last thing a member said about a loan. */
  val Notes = projection("Notes", by = Member)(Option.empty[Personal[String, String]])
    .on(lent)((_, event) => Some(event.data.note))

  val Popularity = readModel(Lendings, int, version = 1, Inline)

  val Guestbook = readModel(Notes, personal(Member, string).nullable, version = 1, Async)

  val lend = command[Lent]("Lend").emits(lent).decide((input, _, _, _) => Right(Accept(List(lent(input)), ())))

  val thank = command[Thanked]("Thank")
    .emits(thanked)
    .decide((input, _, _, _) => Right(Accept(List(thanked(input)), ())))

  /** Thanks a member for every loan. */
  val thankBorrowers = automation("ThankBorrowers")
    .triggeredBy(lent)
    .issues(thank)((event, _, _) => Some(Thanked(event.data.member)))
    .metadata(_ => "automaton")

  /** The first version of the application. */
  val model = EventModel("Library")(
    events,
    constraints = EmptyTuple,
    commands = (lend, thank),
    readModels = (Popularity, Guestbook),
    automations = thankBorrowers
  )

  /** Settings under which a store takes over at once, although a store of the version before is still open. */
  val impatient: Store.Settings = Store.Settings(handover = Duration.Zero)

  val loan: Lent = Lent(book = "emma", member = "ada", note = Revealed("ada", "for Grace"))

  /** What a store appends when a member borrows the book. */
  val borrowed = lent(loan)

  /** The second version, which also knows when the library closed: whatever the first one writes would fit its tables.
    */
  val later = EventModel("Library")(
    events ++ Events(event("Closed")(field("day", string).toRecord)),
    constraints = EmptyTuple,
    commands = (lend, thank),
    readModels = (Popularity, Guestbook),
    automations = thankBorrowers
  )

  /** Releases with loans alone, and what each of them changed about what a store of it holds. */
  object Loans:
    val model = EventModel("Library")(Events(lent), commands = EmptyTuple)

    val thanks = EventModel("Library")(Events(lent, thanked), commands = EmptyTuple)

    /** Refuses the loan of a book without a name. */
    val constrained = EventModel("Library")(
      Events(
        event("Lent")(
          (field("book", string(std.text.required)) :*
            field("member", string) :*
            field("note", personal(Member, string))).to[Lent]
        ).tags(event => (Book.of(event.book), Member.of(event.member)))
      ),
      commands = EmptyTuple
    )

    /** A loan in a version that the first release doesn't know. */
    val revised = event("Lent", version = 2)(lending)
      .tags(event => (Book.of(event.book), Member.of(event.member)))
      .upcastFrom(1, lending)(lent => lent)

    val versioned = EventModel("Library")(Events(revised), commands = EmptyTuple)

    /** Lends a book to one member at a time, so its command reads the loans before. */
    val exclusive = EventModel("Library")(Events(lent), Kept.Borrower, lend)

    val tagged = EventModel("Library")(
      Events(
        event("Lent")(lending).tags(event => (Book.of(event.book), Member.of(event.member), tagType("Loan").always))
      ),
      commands = EmptyTuple
    )

    /** Takes the tag for the member from the book, which is another tag unless they share a name. */
    val moved = EventModel("Library")(
      Events(event("Lent")(lending).tags(event => (Book.of(event.book), Member.of(event.book)))),
      commands = EmptyTuple
    )

    val erased = EventModel("Library")(
      Events(event("Lent")(lending).tags(event => (Book.of(event.book), Member.of(event.member))).erases(Member)),
      commands = EmptyTuple
    )

    /** Tags a loan with the member first. */
    val reordered = EventModel("Library")(
      Events(event("Lent")(lending).tags(event => (Member.of(event.member), Book.of(event.book)))),
      commands = EmptyTuple
    )

    /** Refuses an event recorded by nobody. */
    val recorded =
      given Metadata[String] = metadata(string(std.text.required))
      EventModel("Library")(Events(lent), commands = EmptyTuple)

  /** Releases of the first version's read models and automations, and what each of them changed. */
  object Changed:
    val Recounted = readModel(Lendings, int, version = 2, Inline)

    val version =
      EventModel("Library")(events, EmptyTuple, (lend, thank), (Recounted, Guestbook), thankBorrowers)

    val delivery = EventModel("Library")(
      events,
      EmptyTuple,
      (lend, thank),
      (readModel(Lendings, int, version = 1, Async), Guestbook),
      thankBorrowers
    )

    val readModels = EventModel("Library")(events, EmptyTuple, (lend, thank), Popularity, thankBorrowers)

    val automations = EventModel("Library")(events, EmptyTuple, (lend, thank), (Popularity, Guestbook))

  /** Releases that a store of the first version refuses to start with, once it holds a loan. */
  object Refused:
    /** Counts differently without a new version of the read model: its initial state changed. */
    val unversioned = EventModel("Library")(
      events,
      EmptyTuple,
      (lend, thank),
      (
        readModel(projection("Lendings", by = Book)(1).on(lent)((count, _) => count), int, version = 1, Inline),
        Guestbook
      ),
      thankBorrowers
    )

    val retagged = Loans.tagged

  /** Releases that agree with the first version on what a store holds, by what else they changed. */
  object Kept:
    val order = EventModel("Library")(
      Events(forgotten, thanked, lent),
      EmptyTuple,
      (thank, lend),
      (Guestbook, Popularity),
      thankBorrowers
    )

    /** Lends every book twice, and thanks nobody by hand. */
    val lendTwice =
      command[Lent]("Lend").emits(lent).decide((input, _, _, _) => Right(Accept(List(lent(input), lent(input)), ())))

    val commands =
      EventModel("Library")(events, EmptyTuple, (lendTwice, thank), (Popularity, Guestbook), thankBorrowers)

    /** Lends a book to one member at a time. */
    val Borrower = unique("Borrower", value = Book, holder = Member)
      .claimedBy(lent)(value = _.book, holder = _.member)
      .rejects("BookLent")

    val constraints =
      EventModel("Library")(events, Borrower, (lend, thank), (Popularity, Guestbook), thankBorrowers)

    /** Thanks a member for the loan of one book only. */
    val automations = EventModel("Library")(
      events,
      EmptyTuple,
      (lend, thank),
      (Popularity, Guestbook),
      automation("ThankBorrowers")
        .triggeredBy(lent)
        .issues(thank)((event, _, _) => Option.when(event.data.book == "emma")(Thanked(event.data.member)))
        .metadata(_ => "automaton")
    )

    /** Thanks a member a day late at most. */
    val patience = EventModel("Library")(
      events,
      EmptyTuple,
      (lend, thank),
      (Popularity, Guestbook),
      automation("ThankBorrowers")
        .triggeredBy(lent)
        .issues(thank)((event, _, _) => Some(Thanked(event.data.member)))
        .givesUp(after = 1.day)
        .metadata(_ => "automaton")
    )

  /** The tenure that holds the store that `factory` opens. */
  def tenure(factory: Backend.Factory[Task]): Task[Option[Backend.Tenure]] =
    factory.backend.use(_.transaction(_.tenure))

  val ada: Tag = Tag("Member", "ada")

  /** Everything the store that `factory` opens holds that a node of the first version could write. */
  def contents(factory: Backend.Factory[Task]): Task[List[Any]] =
    (factory.keys, factory.open(Store.readModels(model))).tupled.use: (keys, backend) =>
      List(
        backend.head,
        backend.registry,
        backend.versions.map(_.toSet),
        backend.eventTypes.map(_.toSet),
        backend.entries(RunnerId.Automation("Notify"), limit = None),
        backend.runnerLockHolder,
        backend.rows(Popularity.id, List(List("emma"))),
        backend.rows(Guestbook.id, List(List("ada"))),
        keys.get(Set(ada)).map(_.get(ada).contains(KeyStore.Entry.Tombstone)),
        backend.transaction(_.tenure)
      ).sequence

  private val refusal = Defect.Replaced(tenure = TenureNumber(1), by = TenureNumber(2))

  private val replaced = Exit.fail(refusal)

  /** What a node of the first version `writes` to the store that `factory` opens, asking for its transaction once the
    * second version began its tenure and before that is committed, is refused, and none of its transactions commits.
    */
  def refusedAfterWaiting(factory: Backend.Factory[Task])(
      writes: Store[Task, model.type] => Task[Unit]
  ): Task[TestResult] =
    for
      began <- Promise.make[Nothing, Unit]
      asking <- Ref.make[Task[Unit]](ZIO.unit)
      asked <- Promise.make[Nothing, Unit]
      committed <- Ref.make(0)
      asks = asking.get.flatten
      commits = committed.update(_ + 1)
      observed = factory.map: backend =>
        new Forwarding(backend):
          override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
            asks *> backend.transaction(body) <* commits
          override def appending[A](body: Backend.Appending[Task] => Task[A]) =
            asks *> backend.appending(body) <* commits
      paused = factory.map: backend =>
        new Forwarding(backend):
          override def takingOver[A](body: Backend.TakingOver[Task] => Task[A]) =
            backend.takingOver:
              // Long enough after the write asked for its transaction that it is done, unless it waits
              body(_) <* began.succeed(()) *> asked.await *> ZIO.sleep(zio.Duration.fromMillis(500))
      written <- Store[Task](model, observed).use: store =>
        for
          _ <- store.seed("ada")(borrowed)
          _ <- asking.set(asked.succeed(()).unit)
          starting <- Store[Task](later, paused, impatient).use_.fork
          _ <- began.await *> committed.set(0)
          written <- writes(store).exit
          _ <- starting.join
        yield written
      committed <- committed.get
    yield assertTrue(written == replaced, committed == 0)

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    /** The numbers of the tenures in which `first` and then `second` hold a new store, the latter opened as `change`
      * says.
      */
    def tenures[
        X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton,
        Y <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton
    ](
        first: X,
        second: Y,
        change: Backend.Factory[Task] => Backend.Factory[Task]
    ): Task[List[TenureNumber]] =
      for
        factory <- database
        before <- Store[Task](first, factory).use(_ => tenure(factory))
        after <- Store[Task](second, change(factory)).use(_ => tenure(factory))
      yield List(before, after).flatMap(_.map(_.number))

    /** `second` takes the store over from `first`. */
    def parting(changed: String)[
        X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton,
        Y <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton
    ](first: X, second: Y, change: Backend.Factory[Task] => Backend.Factory[Task] = identity) =
      test(changed)(
        tenures(first, second, change).map(numbers => assertTrue(numbers == List(1, 2).map(TenureNumber(_))))
      )

    /** `second` shares the store with `first`. */
    def sharing(changed: String)[
        X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton,
        Y <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton
    ](first: X, second: Y) =
      test(changed)(
        tenures(first, second, identity).map(numbers => assertTrue(numbers == List(1, 1).map(TenureNumber(_))))
      )

    /** Thanks as the first version stores them. */
    val stored = NewEvent(
      UUID(0, 1),
      "Thanked",
      version = 1,
      List(ada),
      data = io.circe.Json.obj("member" -> io.circe.Json.fromString("ada")),
      metadata = io.circe.Json.fromString("ada"),
      recorded = Instant.EPOCH
    )

    /** What a node of the first version `writes` is refused once the second version took its store over, and nothing of
      * it is stored. The store holds a loan, whose runners ran before the takeover, and what the second version
      * `appended`.
      */
    def refused(name: String, settings: Store.Settings = Store.Settings.default)(
        appended: Emitted["Lent" | "Thanked" | "Forgotten"]*
    )(writes: Store[Task, model.type] => Task[Any]) =
      on(name): factory =>
        Store[Task](model, factory, settings).use: store =>
          for
            _ <- store.seed("ada")(borrowed)
            _ <- store.settle
            _ <- Store[Task](later, factory, impatient).use(_.seed("ada")(appended*))
            before <- contents(factory)
            written <- writes(store).exit
            after <- contents(factory)
          yield assertTrue(written == replaced, after == before)

    /** What a store of the first version `commits` on its own, without a caller, is refused once the second version
      * took it over, and nothing of it is stored. The store holds a loan that no runner of the first version saw, and
      * one that none of the second did. `prepared` is what the first version committed before.
      */
    def uncommitted(name: String, prepared: Backend[Task] => Task[Any] = _ => ZIO.unit)(
        commits: (Backend[Task], Commits[Task]) => Task[Any]
    ) =
      on(name): factory =>
        val readModels = Store.readModels(model)
        for
          _ <- Store[Task](model, factory).use(_.seed("ada")(borrowed))
          tenure <- tenure(factory).someOrFail(IllegalStateException("No version holds the store"))
          (written, before, after) <- (
            factory.keys,
            factory.open(readModels).evalMap(Tenured[Task](_, tenure, Signal.ignore))
          ).tupled
            .use: (keys, backend) =>
              for
                _ <- prepared(backend)
                _ <- Store[Task](later, factory).use(_.seed("ada")(borrowed))
                before <- contents(factory)
                written <- commits(backend, Commits(backend, readModels, Encryption.reveal(keys))).exit
                after <- contents(factory)
              yield (written, before, after)
        yield assertTrue(written == replaced, after == before)

    val Seq(popularity, guestbook) =
      Seq(Popularity.id, Guestbook.id).map(id => Store.readModels(model).find(_.id == id).get): @unchecked
    val notify = RunnerId.Automation("Notify")

    /** What `notify` started and isn't done with. */
    val started = Backend.Entry(
      Backend.Entry.Taken.Event(Position(1)),
      due = Instant.EPOCH,
      failure = None,
      Some(Backend.Entry.Start(UUID(1, 1), at = Backend.Moment(Instant.EPOCH, paused = java.time.Duration.ZERO)))
    )

    /** How long a test waits for what has to happen, only so that one that hangs fails. What takes runners milliseconds
      * alone may take them many seconds beside tests that keep every core busy.
      */
    val patience = 3.minutes

    /** Polling every few milliseconds, so the runners notice a takeover soon. */
    val polling = Store.Settings(poll = 10.milliseconds, standby = 100.milliseconds, timeout = patience)

    def isReplaced(signal: Signal): Boolean = signal match
      case _: Signal.Tenure.Replaced => true
      case _                         => false

    /** Waits until `condition` holds. */
    def until(condition: Task[Boolean]): Task[Unit] =
      condition
        .repeat(Schedule.spaced(zio.Duration.fromScala(polling.poll)) *> Schedule.recurUntil[Boolean](identity))
        .timeoutFail(IllegalStateException("The runners didn't notice the takeover"))(zio.Duration.fromScala(patience))
        .unit

    val node = UUID(1, 1)

    /** A takeover waits for a transaction in which a node of the first version `writes` already, and lets it commit.
      * What the node then `ends` in is up to whether it goes on to another one.
      */
    def awaited(name: String, ends: Exit[Throwable, Unit] => Boolean)(
        writes: Store[Task, model.type] => Task[Unit]
    ) =
      on(s"a takeover waits for the transaction of $name"): factory =>
        for
          order <- Ref.make(List.empty[String])
          interleave <- Ref.make[Task[Unit]](ZIO.unit)
          opened <- Promise.make[Nothing, Unit]
          attempted <- Promise.make[Nothing, Unit]
          pause = interleave.getAndSet(ZIO.unit).flatten
          paused = factory.map: backend =>
            new Forwarding(backend):
              override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                backend.transaction(body(_) <* pause)
              override def appending[A](body: Backend.Appending[Task] => Task[A]) =
                backend.appending(body(_) <* pause)
          observed = factory.map: backend =>
            new Forwarding(backend):
              override def takingOver[A](body: Backend.TakingOver[Task] => Task[A]) =
                attempted.succeed(()) *> backend.takingOver: transaction =>
                  body:
                    new Forwarding.TakingOver(transaction):
                      // It may start over before that, as the runner's automation appends the first thanks
                      override def begin(version: Fingerprint) =
                        transaction.begin(version) <* order.update(_ :+ "taken over")
          (written, started) <- Store[Task](model, paused).use: store =>
            for
              _ <- store.seed("ada")(borrowed)
              // Long enough after the attempt that the takeover would be done, unless it waits. A store in memory
              // waits before that, as every transaction there waits for every other one, so the attempt never comes
              _ <- interleave.set:
                opened.succeed(()) *> attempted.await.timeout(zio.Duration.fromSeconds(3)) *>
                  ZIO.sleep(zio.Duration.fromMillis(500)) *> order.update(_ :+ "committed")
              writing <- writes(store).fork
              _ <- opened.await
              started <- Store[Task](later, observed, impatient).use_.exit
              written <- writing.join.exit
            yield (written, started)
          order <- order.get
        yield assertTrue(order == List("committed", "taken over"), started.isSuccess, ends(written))

    /** What a node of the first version `writes` while a takeover runs waits for it, and is refused. */
    def waiting(name: String)(writes: Store[Task, model.type] => Task[Unit]) =
      on(s"$name that waits for a takeover is refused")(refusedAfterWaiting(_)(writes))

    /** `release` is refused as `refusal` says, and the first version still writes to the store it was to take over. */
    def kept[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton](name: String)(release: X)(
        refusal: PartialFunction[Throwable, Boolean]
    ) =
      on(name): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed("ada")(borrowed)
            before <- contents(factory)
            refused <- Store[Task](release, factory).use_.either
            after <- contents(factory)
            appended <- store.seed("ada")(borrowed).exit
          yield assertTrue(refused.left.exists(refusal.isDefinedAt), after == before, appended.isSuccess)

    /** `release` gives other tags to the loan that a node of the first version appends once the release judged the
      * store, which held the loans `before`, and before it takes the store over. So it is refused all the same.
      */
    def overtaken[X <: EventModel[?, ?, ?, ?, ?, ?, ?, ?] & Singleton](name: String)(release: X)(before: Lent*) =
      on(name): factory =>
        Store[Task](Loans.model, factory).use: store =>
          for
            _ <- store.seed("ada")(before.map(lent(_))*)
            interleave <- Ref.make(store.seed("ada")(borrowed))
            overtaking = factory.map: backend =>
              new Forwarding(backend):
                override def takingOver[A](body: Backend.TakingOver[Task] => Task[A]) =
                  interleave.getAndSet(ZIO.unit).flatten *> backend.takingOver(body)
            refused <- Store[Task](release, overtaking, impatient).use_.either
            tenure <- tenure(factory)
            appended <- store.seed("ada")(borrowed).exit
          yield assertTrue(
            refused.left.exists { case _: Defect.Retagged => true; case _ => false },
            tenure.map(_.number) == Some(TenureNumber(1)),
            appended.isSuccess
          )

    suite("Takeovers")(
      on("two nodes of one version share the store: both write, in the tenure the first one began"): factory =>
        (Store[Task](model, factory), Store[Task](model, factory)).tupled.use: (first, second) =>
          for
            began <- tenure(factory)
            results <- List(first, second, first).traverse(_.execute(lend)(loan, "ada"))
            after <- tenure(factory)
            count <- second.get(Popularity, "emma")
          yield assertTrue(
            began.map(_.number) == Some(TenureNumber(1)),
            after == began,
            results.forall(_.isRight),
            count == 3
          ),
      on("nodes of one version that start at once on a new store begin one tenure"): factory =>
        for
          _ <- ZIO.foreachParDiscard(List.range(0, 4))(_ => Store[Task](model, factory).use_)
          tenure <- tenure(factory)
        yield assertTrue(tenure.map(_.number) == Some(TenureNumber(1))),
      suite("Another application version is one that changed")(
        parting("which event types there are")(Loans.model, Loans.thanks),
        parting("the version of an event type")(Loans.model, Loans.versioned),
        parting("the schema of an event type")(Loans.model, Loans.constrained),
        parting("the tags of an event type")(Loans.model, Loans.tagged),
        parting("what an event type erases")(Loans.model, Loans.erased),
        parting("the schema of the metadata")(Loans.model, Loans.recorded),
        parting("which read models there are")(model, Changed.readModels),
        parting("the version of a read model")(model, Changed.version),
        parting("the delivery of a read model")(model, Changed.delivery),
        parting("which automations there are")(model, Changed.automations),
        parting("the version of Grimm's own tables")(
          model,
          model,
          _.map(backend => new Forwarding(backend) { override val format: Int = backend.format + 1 })
        )
      ),
      suite("It is still the same application version if it changed")(
        sharing("the order of what it declares")(model, Kept.order),
        sharing("the order of an event type's tags")(Loans.model, Loans.reordered),
        sharing("a command")(model, Kept.commands),
        sharing("a constraint")(model, Kept.constraints),
        sharing("what an automation does")(model, Kept.automations),
        sharing("for how long an automation tries an event")(model, Kept.patience)
      ),
      suite("Once another version took the store over, the one before is refused")(
        refused("an append")()(_.seed("ada")(borrowed)),
        refused("a command")()(_.execute(lend)(loan, "ada")),
        refused("the last attempt of a command", Store.Settings(retries = 0))()(_.execute(lend)(loan, "ada")),
        refused("the command of an automation")(borrowed)(_.step(thankBorrowers)),
        refused("moving the checkpoint of an automation")(thanked(Thanked("ada")))(_.step(thankBorrowers)),
        refused("an erasure, which destroys no key")(forgotten(Forgotten("ada")))(_.settle),
        uncommitted("a catch-up")((_, commits) => commits.stepTowardsHead(guestbook, batch = 10)),
        uncommitted("a rebuild")((_, commits) => commits.rebuild(popularity, NonEmptyList.one(List("emma")))),
        uncommitted("registering a read model version"): (backend, _) =>
          backend.register(Store.readModels(Changed.version).find(_.id == ReadModel.Id("Lendings", 2)).get),
        uncommitted("making a read model version current")((backend, _) => backend.replace(popularity)),
        uncommitted("recording the tags of its event types"): (backend, _) =>
          backend.transaction(_.record(Map("Closed" -> Tagging(lent)))),
        uncommitted("registering a runner"): (backend, _) =>
          backend.swap(notify, from = None, Some(Backend.Registration(Position.start, failure = None))),
        uncommitted("writing that a runner started an event")((backend, _) =>
          backend.transaction(_.writeEntry(notify, started))
        ),
        uncommitted(
          "writing that a runner started an event again",
          prepared = _.transaction(_.writeEntry(notify, started.copy(start = None)))
        )((backend, _) => backend.transaction(_.swapEntry(notify, started.copy(start = None), Some(started)))),
        uncommitted(
          "setting an event aside",
          prepared = _.transaction(_.writeEntry(notify, started))
        ): (backend, _) =>
          val since = Backend.Moment(Instant.EPOCH, paused = java.time.Duration.ZERO)
          val failure = Backend.Entry.Failure(since, times = 1, "java.lang.IllegalStateException")
          backend.transaction(_.swapEntry(notify, started, Some(started.copy(failure = Some(failure), start = None))))
        ,
        uncommitted(
          "being done with an event",
          prepared = _.transaction(_.writeEntry(notify, started))
        )((backend, _) => backend.transaction(_.deleteEntry(notify, started.taken)))
      ),
      suite("What runs while another version takes the store over")(
        on("an append is refused, or it is stored and in the read models of the new version"): factory =>
          Store[Task](model, factory).use: store =>
            // Lends the book until it is refused, and says how often it was lent and what ended it
            def lendingAgain(count: Int): Task[(Int, Exit[Throwable, Unit])] =
              store
                .seed("ada")(borrowed)
                .exit
                .flatMap(result => if result.isSuccess then lendingAgain(count + 1) else ZIO.succeed((count, result)))
            for
              lenders <- ZIO.foreach(List.range(0, 4))(_ => lendingAgain(0).fork)
              takenOver <- until(store.get(Popularity, "emma").map(_ > 0)) *>
                Store[Task](Changed.version, factory, impatient).use: next =>
                  ZIO.foreach(lenders)(_.join).flatMap(ended => next.get(Changed.Recounted, "emma").map((ended, _)))
              (ended, recounted) = takenOver
            yield assertTrue(ended.forall((_, result) => result == replaced), recounted == ended.map(_._1).sum)
        ,
        awaited("an append", ends = _.isSuccess)(_.seed("ada")(borrowed)),
        awaited("a runner", ends = result => result.isSuccess || result == replaced)(_.settle.unit),
        waiting("an append")(_.seed("ada")(borrowed)),
        waiting("a step of a runner")(_.settle.unit)
      ) @@ TestAspect.withLiveClock,
      on("a command that fails on what the other version appended is refused, and its store reports that"): factory =>
        for
          (record, recorded) <- Conformance.recording
          refused <- Store[Task](Loans.exclusive, factory, signals = record).use: store =>
            Store[Task](Loans.versioned, factory, impatient).use(_.seed("ada")(Loans.revised(loan))) *>
              store.execute(lend)(loan, "ada").exit
          signals <- recorded
        yield assertTrue(
          refused == replaced,
          signals.filter(isReplaced) == List(Signal.Tenure.Replaced(tenure = TenureNumber(1), by = TenureNumber(2)))
        ),
      on("a version that comes back begins a tenure of its own, and the one it replaced is refused"): factory =>
        (
          Store[Task](model, factory),
          Store[Task](later, factory, impatient),
          Store[Task](model, factory, impatient)
        ).tupled.use: (first, second, back) =>
          for
            refusedFirst <- first.seed("ada")(borrowed).exit
            refusedSecond <- second.seed("ada")(borrowed).exit
            accepted <- back.seed("ada")(borrowed).exit
            tenure <- tenure(factory).map(_.map(_.number))
          yield assertTrue(
            refusedFirst == Exit.fail(Defect.Replaced(tenure = TenureNumber(1), by = TenureNumber(3))),
            refusedSecond == Exit.fail(Defect.Replaced(tenure = TenureNumber(2), by = TenureNumber(3))),
            accepted.isSuccess,
            tenure == Some(TenureNumber(3))
          ),
      on("a store that was opened before it had tenures is taken over by the next start"): factory =>
        val readModels = Store.readModels(model)
        for
          // What a release before tenures left: its read models and an event
          _ <- Conformance
            .committing(factory, readModels)
            .use: (backend, commits) =>
              readModels.traverse_(readModel => backend.register(readModel) *> backend.replace(readModel)) *>
                commits.append(NonEmptyList.one(stored), condition = None)
          before <- tenure(factory)
          (after, appended) <- Store[Task](model, factory).use: store =>
            (tenure(factory), store.seed("ada")(borrowed).exit).tupled
        yield assertTrue(before.isEmpty, after.map(_.number) == Some(TenureNumber(1)), appended.isSuccess)
      ,
      suite("A start that is refused leaves the store to the version that holds it")(
        kept("if a read model changed without a new version")(Refused.unversioned) { case _: Defect.Unversioned =>
          true
        },
        kept("if the tags of an event type changed")(Refused.retagged) { case _: Defect.Retagged => true },
        overtaken("if the first event of an event type with other tags is appended while it starts")(Loans.tagged)(),
        overtaken("if an event that it would tag otherwise is appended while it starts")(Loans.moved)(
          loan.copy(book = "ada")
        )
      ),
      on("a history can't be imported once an application version took the store over"): factory =>
        val history = Stream(List(Imported(borrowed, recorded = Instant.EPOCH, metadata = "ada")))
        for
          _ <- factory.backend.use(_.takingOver(_.begin(Fingerprint.erasure(Map.empty))))
          refused <- Import[Task](model, factory, since = Instant.EPOCH)(history).exit
        yield assertTrue(refused == Exit.fail(Defect.Unimportable("it was opened before")))
      ,
      suite("The runners of a version that was replaced")(
        on("stop for good and give up their lock, which its store reports once"): factory =>
          for
            (record, recorded) <- Conformance.recording
            (caughtUp, refused, free) <- Store[Task](model, factory, polling, record).use: store =>
              store.runners.surround:
                for
                  accepted <- store.execute(lend)(loan, "ada").accepted
                  caughtUp <- store.await(Guestbook, accepted.position)
                  _ <- Store[Task](later, factory, impatient).use(
                    _.seed("ada")(borrowed, forgotten(Forgotten("ada")))
                  )
                  _ <- until(recorded.map(_.exists(isReplaced)))
                  refused <- store.execute(lend)(loan, "ada").exit
                  // As long as they take to ask for their lock and to step many times over
                  _ <- ZIO.sleep(zio.Duration.fromScala(polling.standby * 10))
                  free <- Deploys.node(factory, "library").use(RunnerLocks.free(_, TenureNumber(1)))
                yield (caughtUp, refused, free)
            signals <- recorded
            // What a runner that backs off reports, or one that takes the lock again
            others = signals.dropWhile(!isReplaced(_)).filter { case _: Signal.Runner => true; case _ => false }
          yield assertTrue(
            caughtUp.isRight,
            signals.filter(isReplaced) == List(Signal.Tenure.Replaced(tenure = TenureNumber(1), by = TenureNumber(2))),
            others.isEmpty,
            refused == replaced,
            free
          ),
        on("stop even if they stand by, and never ask for the lock again that another node of theirs still holds"):
          factory =>
            for
              (record, recorded) <- Conformance.recording
              asks <- Ref.make(0)
              counted = Deploys.withNodes(factory): node =>
                new Forwarding.Node(node):
                  override def runnerLock(tenure: TenureNumber) =
                    Resource.eval(asks.update(_ + 1)) *> node.runnerLock(tenure)
              (stopped, after) <- Store[Task](model, counted, polling, record).use: store =>
                (Deploys.node(factory, "library").flatMap(_.runnerLock(TenureNumber(1))) *> store.runners).surround:
                  for
                    _ <- until(asks.get.map(_ > 1))
                    _ <- Store[Task](later, factory, impatient).use_
                    _ <- until(recorded.map(_.exists(isReplaced)))
                    stopped <- asks.get
                    _ <- ZIO.sleep(zio.Duration.fromScala(polling.standby * 10))
                    after <- asks.get
                  yield (stopped, after)
              signals <- recorded
            yield assertTrue(after == stopped, !signals.exists { case _: Signal.Runner => true; case _ => false })
        ,
        on("stop even if they fail on what the other version deleted, and never back off"): factory =>
          for
            (record, recorded) <- Conformance.recording
            (hinted, hint) <- Deploys.hinting(factory)
            _ <- Store[Task](model, hinted, polling, record).use: store =>
              store.runners.surround:
                for
                  accepted <- store.execute(lend)(loan, "ada").accepted
                  _ <- store.await(Guestbook, accepted.position)
                  _ <- store.awaitErasure(accepted.position)
                  _ <- Store[Task](Changed.automations, factory, impatient).use_
                  // Nothing was appended since, so only the automation without a checkpoint can notice
                  _ <- hint
                  _ <- until(recorded.map(_.exists(isReplaced)))
                yield ()
            signals <- recorded
          yield assertTrue(!signals.exists { case _: Signal.Runner.BackingOff => true; case _ => false }),
        on("end without an error if several of them are refused at once, and only once all of them stopped"): factory =>
          val readModels = Store.readModels(model)
          for
            _ <- Store[Task](model, factory).use_
            taken <- Promise.make[Nothing, Unit]
            stepping <- Ref.make(0)
            ended <- (
              factory.keys,
              factory.open(readModels).mproduct(_.node(node, Fingerprint.stored("library")))
            ).tupled.use: (keys, opened) =>
              val (backend, node) = opened
              // The runners take their lock, and are refused every write after that
              val refusing = new Forwarding(backend):
                override def transaction[A](body: Backend.Transaction[Task] => Task[A]) =
                  taken.isDone.flatMap(if _ then ZIO.fail(refusal) else backend.transaction(body))
              val commits = Commits(refusing, readModels, Encryption.reveal(keys))
              val refused = taken.await *> ZIO.fail(refusal)
              // Takes a while to stop, as one does that waits for the database
              val slow = ZIO.never.onInterrupt(_ => ZIO.sleep(zio.Duration.fromMillis(100)))
              val runners = List("First" -> refused, "Second" -> refused, "Third" -> slow, "Fourth" -> refused).map:
                (name, step) =>
                  Runners.Looped[Task](
                    RunnerId.Automation(name),
                    Resource.pure(_ =>
                      ZIO.acquireReleaseWith(stepping.update(_ + 1))(_ => stepping.update(_ - 1))(_ => step)
                    ),
                    failedAt = _ => ZIO.succeed(Position.start)
                  )
              Runners
                .run(
                  refusing,
                  commits,
                  readModels = Nil,
                  ErasureRunner(refusing, commits, keys, model.erasing, readModels),
                  runners,
                  polling,
                  node,
                  TenureNumber(1),
                  signal =>
                    signal match
                      case Signal.Runner.LockTaken(_) =>
                        ZIO.sleep(zio.Duration.fromMillis(50)) *> taken.succeed(()).unit
                      case _ => ZIO.unit
                )
                .exit
                .timeout(zio.Duration.fromScala(patience))
                .zip(stepping.get)
          yield assertTrue(ended == (Some(Exit.unit), 0))
      ) @@ TestAspect.withLiveClock
    )
