package io.taig.grimm.scenario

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
import io.taig.grimm.ReadModel
import io.taig.grimm.Tag
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Fingerprint
import io.taig.grimm.store.Key
import io.taig.grimm.store.KeyStore
import io.taig.grimm.store.RunnerId
import io.taig.grimm.store.Store
import io.taig.grimm.subject
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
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
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    suite("Erasure")(
      on("a lookup through a personal value never finds a shredded one by what it was, and orders it last"): factory =>
        Store[Task](model, factory).use: store =>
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
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed(author)(
              introduce(ada, "Ada", phone = Some("+44 20 7946 0001")),
              introduce(grace, "Grace", phone = Some("+1 202 555 0100"))
            )
            _ <- store.settle
            revealed <- store.get(PhoneBook, ada)
            _ <- store.execute(eraseMember)(MemberErased(ada), author).accepted
            _ <- store.settle
            profiles <- ZIO.foreach(List(ada, grace))(store.get(Directory, _))
            phones <- ZIO.foreach(List(ada, grace))(store.get(PhoneBook, _))
            found <- store.lookup(Directory.byName)("Ada")
          yield assertTrue(
            revealed == Some(Revealed(ada, "+44 20 7946 0001")),
            profiles == List(
              Some(Fixture.Profile(Shredded(ada), Some(Shredded(ada)))),
              Some(Fixture.Profile(Revealed(grace, "Grace"), Some(Revealed(grace, "+1 202 555 0100"))))
            ),
            phones == List(Some(Shredded(ada)), Some(Revealed(grace, "+1 202 555 0100"))),
            found.isEmpty
          ),
      on("the erasure runner destroys the subject's key before it rebuilds a row"): factory =>
        for
          log <- Ref.make(List.empty[String])
          logged = Backend.Factory(
            factory.keys.map(keys => recording(keys, subject => log.update(_ :+ s"destroy ${subject.show}"))),
            readModels =>
              factory
                .open(readModels)
                .map: backend =>
                  new Forwarding(backend):
                    // A rebuild writes its rows over what is stored
                    override def appending[A](body: Backend.Appending[Task] => Task[A]) =
                      backend.appending: transaction =>
                        body:
                          new Forwarding.Appending(transaction):
                            override def write(
                                readModel: Backend.ReadModel,
                                rows: List[Backend.Folded],
                                overwrite: Boolean
                            ) =
                              log.update(_ :+ s"rebuild ${readModel.id.show}").when(overwrite) *>
                                super.write(readModel, rows, overwrite)
          )
          _ <- Store[Task](model, logged).use: store =>
            store
              .seed(author)(introduce(ada, "Ada", phone = Some("+44 20 7946 0001")), memberErased(MemberErased(ada))) *>
              store.settle
          logged <- log.get
        yield assertTrue(logged.headOption == Some("destroy Member:ada"), logged.exists(_.startsWith("rebuild"))),
      on("a command that races an erasure writes values that read shredded once the key is destroyed"): factory =>
        for
          racing <- Ref.make[Task[Unit]](ZIO.unit)
          raced = factory.map(backend => BeforeAppend(backend, racing.getAndSet(ZIO.unit).flatten))
          outcome <- Store[Task](model, raced).use: store =>
            for
              _ <- store.seed(author)(introduce(ada, "Ada"), memberErased(MemberErased(ada)))
              // The command has its key already when the erasure runner destroys it, right before the append
              _ <- racing.set(store.settle.unit)
              accepted <- store.execute(reintroduce)(Fixture.Profile(Revealed(ada, "Ada L."), None), author)
              profile <- store.get(Directory, ada)
            yield (accepted.isRight, profile)
        yield assertTrue(outcome == (true, Some(Fixture.Profile(Shredded(ada), None)))),
      on("a command that writes a revealed value once the subject's tombstone exists fails as a defect"): factory =>
        Store[Task](model, factory).use: store =>
          for
            _ <- store.seed(author)(introduce(ada, "Ada"), memberErased(MemberErased(ada)))
            _ <- store.settle
            refused <- store.execute(reintroduce)(Fixture.Profile(Revealed(ada, "Ada L."), None), author).exit
          yield assertTrue(refused.causeOption.flatMap(_.failureOption) == Some(Defect.Erased(Tag("Member", "ada")))),
      on(
        "an erasure runner declared for other erasure event types starts from the start, and is the one registered"
      ): factory =>
        val erasures = factory.backend.use(_.registry).map(_.keySet.collect { case id: RunnerId.Erasure => id })
        for
          destroyed <- Ref.make(0)
          counted = Backend.Factory(factory.keys.map(recording(_, _ => destroyed.update(_ + 1))), factory.open)
          before <- Store[Task](unerasing, counted).use: store =>
            store.seed(author)(introduce(ada, "Ada"), unerasedMember(MemberErased(ada))) *> store.settle *>
              store.get(Directory, ada)
          unerased <- erasures
          after <- Store[Task](model, counted).use(store => store.settle *> store.get(Directory, ada))
          once <- destroyed.get
          erased <- erasures
          again <- Store[Task](model, counted).use(store => store.settle *> store.get(Directory, ada))
          twice <- destroyed.get
          kept <- erasures
        yield assertTrue(
          before == Some(Fixture.Profile(Revealed(ada, "Ada"), None)),
          unerased == Set(RunnerId.Erasure(Fingerprint.erasure(Map.empty))),
          after == Some(Fixture.Profile(Shredded(ada), None)),
          erased == Set(RunnerId.Erasure(Fingerprint.erasure(Map("MemberErased" -> Set("Member"))))),
          again == after,
          once == 1,
          twice == 1,
          kept == erased
        )
      ,
      on(
        "an erasure event type declared to erase another tag type starts a new erasure runner from the start, which erases the newly covered subject of a past event"
      ): factory =>
        val erasures = factory.backend.use(_.registry).map(_.keySet.collect { case id: RunnerId.Erasure => id })
        for
          before <- Store[Task](departingMembers, factory).use: store =>
            store.seed(author)(
              introduce(ada, "Ada"),
              moved(Moved(home, Revealed(home, "221B Baker Street"))),
              departed(Departed(ada, home))
            ) *> store.settle *> ZIO.foreach(List(store.get(Directory, ada), store.get(Addresses, home)))(identity)
          after <- Store[Task](departingHouseholds, factory).use: store =>
            store.settle *> store.get(Addresses, home)
          registered <- erasures
        yield assertTrue(
          before == List(
            Some(Fixture.Profile(Shredded(ada), None)),
            Some(Revealed(home, "221B Baker Street"))
          ),
          after == Some(Shredded(home)),
          registered == Set(RunnerId.Erasure(Fingerprint.erasure(Map("Departed" -> Set("Household", "Member")))))
        )
    )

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
  val memberErased = event("MemberErased")(erasingMember).tags(event => Member.of(event.member)).erases(Member)

  /** The same event type, before it was declared to erase anything. */
  val unerasedMember = event("MemberErased")(erasingMember).tags(event => Member.of(event.member))

  /** What each member told the library about themself. */
  val Profiles = projection("Profiles", by = Member)(Option.empty[Profile])
    .on(introduced)((_, event) => Some(event.data.profile))

  /** The members, found by their name, or listed by it, as long as it is revealed. */
  object Directory extends ReadModel(Profiles, Fixture.profile.nullable, version = 1, Inline):
    val byName = lookup(profile => Equal(profile.present.name.revealed, string)).list
    val alphabetical = lookup(profile => Ascending(profile.present.name.revealed, string)).list

  /** Each member's phone number, if they gave one. */
  val Phones = projection("Phones", by = Member)(Option.empty[Personal[MemberId, String]])
    .on(introduced)((_, event) => event.data.profile.phone)

  val PhoneBook = readModel(Phones, personal(Member, string).nullable, version = 1, Async)

  val eraseMember = command[MemberErased]("EraseMember")
    .emits(memberErased)
    .decide((input, _, _, _) => Right(Accept(List(memberErased(input)), ())))

  /** Introduces the author again, with the profile given. */
  val reintroduce = command[Fixture.Profile]("Reintroduce")
    .emits(introduced)
    .decide: (profile, _, _, _) =>
      Right(Accept(List(introduced(Fixture.Introduced(profile.name.subject, profile))), ()))

  val model = EventModel("Erasing")(
    Events(introduced, memberErased),
    constraints = EmptyTuple,
    commands = (eraseMember, reintroduce),
    readModels = (Directory, PhoneBook)
  )

  final case class HouseholdId(value: String)

  val householdId: io.taig.otter.Json.Primitive.Text[HouseholdId] = string.to[HouseholdId]

  /** A data subject besides the member: where a household lives is personal. */
  val Household = subject("Household", householdId)

  val home: HouseholdId = HouseholdId("home")

  final case class Moved(household: HouseholdId, address: Personal[HouseholdId, String])

  /** A household moved to the address given. */
  val moved = event("Moved")(
    (field("household", householdId) :* field("address", personal(Household, string))).to[Moved]
  ).tags(event => Household.of(event.household))

  final case class Departed(member: MemberId, household: HouseholdId)

  val departure: io.taig.otter.Json.Record[Departed] =
    (field("member", Fixture.memberId) :* field("household", householdId)).to[Departed]

  /** A member left the library with their household: an erasure event of the member alone. */
  val departed = event("Departed")(departure)
    .tags(event => (Member.of(event.member), Household.of(event.household)))
    .erases(Member)

  /** The same event type, once it was declared to erase the household as well. */
  val departedHousehold = departed.erases(Household)

  /** Each household's address, if it gave one. */
  val Addressed = projection("Addressed", by = Household)(Option.empty[Personal[HouseholdId, String]])
    .on(moved)((_, event) => Some(event.data.address))

  val Addresses = readModel(Addressed, personal(Household, string).nullable, version = 1, Inline)

  /** Members and households, whose departure erases the member alone. */
  val departingMembers = EventModel("Departing")(
    Events(introduced, moved, departed),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = (Directory, Addresses)
  )

  /** The same model, once a departure erases the household as well. */
  val departingHouseholds = EventModel("Departing")(
    Events(introduced, moved, departedHousehold),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = (Directory, Addresses)
  )

  /** The same model, before its erasure event type was declared to erase anything. */
  val unerasing = EventModel("Erasing")(
    Events(introduced, unerasedMember),
    constraints = EmptyTuple,
    commands = EmptyTuple,
    readModels = (Directory, PhoneBook)
  )
