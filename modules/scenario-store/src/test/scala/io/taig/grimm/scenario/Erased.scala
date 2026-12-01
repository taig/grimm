package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.taig.grimm.Accept
import io.taig.grimm.Ascending
import io.taig.grimm.Async
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Inline
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.Position
import io.taig.grimm.Tag
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Key
import io.taig.grimm.store.KeyStore
import io.taig.grimm.store.Store
import io.taig.grimm.store.Timeout
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestAspect
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

/** Erasure as every store carries it out: the erasure runner destroys an erased subject's key, then rebuilds every read
  * model row that held the subject's values, so no derived copy stays readable (ADR 0014).
  */
object Erased:
  import Conformance.accepted
  import Erasing.*

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(f: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(f))

    /** A store of `model` over `factory`, with settings that poll within milliseconds. */
    def store[X <: EventModel[?, ?, ?, ?, ?, ?, ?] & Singleton](factory: Backend.Factory[Task], model: X) =
      Store[Task](model, factory, Conformance.quick)

    /** The head of the store `factory` opens. */
    def head(factory: Backend.Factory[Task]): Task[Position] = factory.backend.use(_.head)

    suite("Erasure")(
      on("a lookup through a personal value never finds a shredded one by what it was, and orders it last"): factory =>
        store(factory, model).use: store =>
          for
            _ <- store.seed(author)(
              introduce(linus, "Linus"),
              introduced(Fixture.Introduced(grace, Fixture.Profile(Shredded(grace), None))),
              introduce(ada, "Ada")
            )
            found <- store.lookup(Directory.byName)("Ada")
            nameless <- store.lookup(Directory.byName)("Grace")
            ordered <- store.lookup(Directory.alphabetical)(())
          yield assertTrue(
            found.map(_.key) == List(ada),
            nameless.isEmpty,
            ordered.map(_.key) == List(ada, linus, grace)
          ),
      on(
        "once the erasure runner passed an erasure event, every row that held the subject's values reads them shredded"
      ): factory =>
        store(factory, model).use: store =>
          store.runners.surround:
            for
              _ <- store.seed(author)(
                introduce(ada, "Ada", phone = Some("+44 20 7946 0001")),
                introduce(grace, "Grace", phone = Some("+1 202 555 0100"))
              )
              introduced <- head(factory)
              _ <- store.await(PhoneBook, introduced)
              revealed <- store.get(PhoneBook, ada)
              erasure <- store.execute(eraseMember)(MemberErased(ada), author).accepted
              erased <- store.awaitErasure(erasure.position)
              profiles <- ZIO.foreach(List(ada, grace))(store.get(Directory, _))
              phones <- ZIO.foreach(List(ada, grace))(store.get(PhoneBook, _))
              found <- store.lookup(Directory.byName)("Ada")
            yield assertTrue(
              revealed == Some(Revealed(ada, "+44 20 7946 0001")),
              erased == Right(()),
              profiles == List(
                Some(Fixture.Profile(Shredded(ada), Some(Shredded(ada)))),
                Some(Fixture.Profile(Revealed(grace, "Grace"), Some(Revealed(grace, "+1 202 555 0100"))))
              ),
              phones == List(Some(Shredded(ada)), Some(Revealed(grace, "+1 202 555 0100"))),
              found.isEmpty
            )
      ,
      on("the erasure runner destroys the subject's key before it rebuilds a row"): factory =>
        for
          log <- Ref.make(List.empty[String])
          logged = Backend.Factory(
            factory.keys.map(keys => recording(keys, subject => log.update(_ :+ s"destroy ${subject.show}"))),
            (readModels, reveal) =>
              factory
                .open(readModels, reveal)
                .map: backend =>
                  new BeforeAppend(backend, ZIO.unit):
                    override def rebuild(readModel: Backend.ReadModel, keys: NonEmptyList[List[String]]) =
                      log.update(_ :+ s"rebuild ${readModel.id.show}") *> super.rebuild(readModel, keys)
          )
          _ <- store(logged, model).use: store =>
            store
              .seed(author)(introduce(ada, "Ada", phone = Some("+44 20 7946 0001")), memberErased(MemberErased(ada))) *>
              store.settle
          logged <- log.get
        yield assertTrue(logged.headOption == Some("destroy Member:ada"), logged.exists(_.startsWith("rebuild"))),
      on("a command that races an erasure writes values that read shredded once the key is destroyed"): factory =>
        for
          racing <- Ref.make[Task[Unit]](ZIO.unit)
          raced = factory.map(backend => BeforeAppend(backend, racing.getAndSet(ZIO.unit).flatten))
          outcome <- store(raced, model).use: store =>
            for
              _ <- store.seed(author)(introduce(ada, "Ada"), memberErased(MemberErased(ada)))
              // The command has its key already when the erasure runner destroys it, right before the append
              _ <- racing.set(store.settle)
              accepted <- store.execute(reintroduce)(Fixture.Profile(Revealed(ada, "Ada L."), None), author)
              profile <- store.get(Directory, ada)
            yield (accepted.isRight, profile)
        yield assertTrue(outcome == (true, Some(Fixture.Profile(Shredded(ada), None)))),
      on("a command that writes a revealed value once the subject's tombstone exists fails as a defect"): factory =>
        store(factory, model).use: store =>
          for
            _ <- store.seed(author)(introduce(ada, "Ada"), memberErased(MemberErased(ada)))
            _ <- store.settle
            refused <- store.execute(reintroduce)(Fixture.Profile(Revealed(ada, "Ada L."), None), author).exit
          yield assertTrue(refused.causeOption.flatMap(_.failureOption) == Some(Defect.Erased(Tag("Member", "ada")))),
      on("the erasure runner starts over from the start when the erasure event types change, and only then"): factory =>
        for
          destroyed <- Ref.make(0)
          counted = Backend.Factory(factory.keys.map(recording(_, _ => destroyed.update(_ + 1))), factory.open)
          before <- store(counted, unerasing).use: store =>
            store.seed(author)(introduce(ada, "Ada"), memberErased(MemberErased(ada))) *> store.settle *>
              store.get(Directory, ada)
          after <- store(counted, model).use(store => store.settle *> store.get(Directory, ada))
          once <- destroyed.get
          again <- store(counted, model).use(store => store.settle *> store.get(Directory, ada))
          twice <- destroyed.get
        yield assertTrue(
          before == Some(Fixture.Profile(Revealed(ada, "Ada"), None)),
          after == Some(Fixture.Profile(Shredded(ada), None)),
          again == after,
          once == 1,
          twice == 1
        ),
      on("a wait for the erasure runner ends on a position no erasure event is at, and gives up if no runner runs"):
        factory =>
          store(factory, model).use: store =>
            for
              _ <- store.seed(author)(introduce(ada, "Ada"))
              position <- head(factory)
              unrun <- store.awaitErasure(position)
              run <- store.runners.surround(store.awaitErasure(position))
            yield assertTrue(unrun == Left(Timeout(Conformance.quick.timeout)), run == Right(()))
      ,
      on("a failing erasure keeps the checkpoint, records the failure at its event, and is erased again later"):
        factory =>
          for
            failing <- Ref.make(true)
            fragile = Backend.Factory(
              factory.keys.map(keys =>
                recording(keys, _ => ZIO.whenZIO(failing.get)(ZIO.fail(IllegalStateException("unavailable"))).unit)
              ),
              factory.open
            )
            outcome <- (store(fragile, model), factory.backend).tupled.use: (store, other) =>
              store.runners.surround:
                for
                  _ <- store.seed(author)(introduce(ada, "Ada"))
                  erasure <- store.execute(eraseMember)(MemberErased(ada), author).accepted
                  recorded <- (ZIO.sleep(zio.Duration.fromMillis(10)) *> other.erasure)
                    .repeatUntil(_.exists(_.failure.isDefined))
                    .timeoutFail(IllegalStateException("No failure was recorded"))(zio.Duration.fromSeconds(5))
                  _ <- failing.set(false)
                  erased <- store.awaitErasure(erasure.position)
                  cleared <- other.erasure
                  profile <- store.get(Directory, ada)
                yield (erasure.position, recorded, erased, cleared, profile)
            (position, recorded, erased, cleared, profile) = outcome
          yield assertTrue(
            recorded.flatMap(_.failure) == Some(Backend.Failure(position, classOf[IllegalStateException].getName)),
            recorded.exists(_.checkpoint.value < position.value),
            erased == Right(()),
            cleared.flatMap(_.failure).isEmpty,
            profile == Some(Fixture.Profile(Shredded(ada), None))
          )
    ) @@ TestAspect.withLiveClock

  /** `keys`, running `destroying` before it destroys a subject's key. */
  def recording(keys: KeyStore[Task], destroying: Tag => Task[Unit]): KeyStore[Task] = new KeyStore[Task]:
    override def createOrGet(subjects: Set[Tag]): Task[Map[Tag, Key]] = keys.createOrGet(subjects)
    override def get(subjects: Set[Tag]): Task[Map[Tag, KeyStore.Entry]] = keys.get(subjects)
    override def destroy(subject: Tag): Task[Unit] = destroying(subject) *> keys.destroy(subject)

/** Members who introduce themselves to the library and may ask it to eraseMember them. */
object Erasing:
  import Fixture.{Member, Profile, given}
  import io.taig.otter.component.JsonComponent.*

  export Members.{ada, author, grace, introduce, introduced, linus}

  final case class MemberErased(member: MemberId)

  val erasingMember: io.taig.otter.Json.Record[MemberErased] =
    field("member", Fixture.memberId).toRecord.to[MemberErased]

  /** Erases the member: an erasure event of the member's values. */
  val memberErased = event("MemberErased")(erasingMember).tags(e => Member.of(e.member)).erases(Member)

  /** The same event type, before it was declared to erase anything. */
  val unerasedMember = event("MemberErased")(erasingMember).tags(e => Member.of(e.member))

  /** What each member told the library about themself. */
  val Profiles = projection("Profiles", by = Member)(Option.empty[Profile])
    .on(introduced)((_, event) => Some(event.data.profile))

  /** The members, found by their name, or listed by it, as long as it is revealed. */
  val Directory = readModel(Profiles, Fixture.profile.nullable, version = 1, Inline)
    .lookup("byName")(profile => Equal(profile.present.name.revealed, string))
    .list
    .lookup("alphabetical")(profile => Ascending(profile.present.name.revealed, string))
    .list

  /** Each member's phone number, if they gave one. */
  val Phones = projection("Phones", by = Member)(Option.empty[Personal[MemberId, String]])
    .on(introduced)((_, event) => event.data.profile.phone)

  val PhoneBook = readModel(Phones, personal(Member, string).nullable, version = 1, Async)

  val eraseMember = command("EraseMember", input = erasingMember)
    .emits(memberErased)
    .decide((input, _, _, _) => Right(Accept(List(memberErased(input)), ())))

  /** Introduces the author again, with the profile given. */
  val reintroduce = command("Reintroduce", input = Fixture.profile)
    .emits(introduced)
    .decide: (profile, _, _, _) =>
      Right(Accept(List(introduced(Fixture.Introduced(profile.name.subject, profile))), ()))

  val model = EventModel("Erasing")(
    Events(introduced, memberErased),
    constraints = EmptyTuple,
    commands = (eraseMember, reintroduce),
    readModels = (Directory, PhoneBook)
  )

  /** The same model, before its erasure event type was declared to erase anything. */
  val unerasing = EventModel("Erasing")(
    Events(introduced, unerasedMember),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = (Directory, PhoneBook)
  )
