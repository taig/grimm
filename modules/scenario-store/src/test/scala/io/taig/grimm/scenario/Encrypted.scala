package io.taig.grimm.scenario

import cats.data.NonEmptyList
import cats.effect.Resource
import io.circe.Json
import io.taig.grimm.Accept
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Fixture
import io.taig.grimm.Fixture.MemberId
import io.taig.grimm.Inline
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Personal.Shredded
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.Tag
import io.taig.grimm.automation
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.personal
import io.taig.grimm.port
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Defect
import io.taig.grimm.store.Key
import io.taig.grimm.store.KeyStore
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Store
import io.taig.grimm.store.StoredEvent
import zio.Ref
import zio.Task
import zio.ZIO
import zio.durationInt
import zio.interop.catz.*
import zio.test.Spec
import zio.test.TestClock
import zio.test.TestResult
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.time.Instant
import java.util.UUID

/** Personal values as every store keeps them: encrypted at rest, revealed on every batch before it is folded or decided
  * on, and shredded once their subject's key is destroyed (ADR 0014).
  */
object Encrypted:
  import Members.*

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    def on(name: String)(body: Backend.Factory[Task] => Task[TestResult]) = test(name)(database.flatMap(body))

    /** A store of the members' model over `factory`. */
    def store(factory: Backend.Factory[Task]): Resource[Task, Store[Task, model.type]] = Store[Task](model, factory)

    /** Every event the backend of `factory` stores, as it stores it. */
    def stored(factory: Backend.Factory[Task]): Task[List[StoredEvent]] =
      factory.backend.use(backend => backend.head.flatMap(backend.read(Query.All, Position.start, _).compile.toList))

    /** Destroys the key of `subject` in the key store of `factory`. */
    def destroy(factory: Backend.Factory[Task], subject: MemberId): Task[Unit] =
      factory.keys.use(_.destroy(Tag("Member", subject.value)))

    suite("Personal values")(
      on("a store holds every personal value as an envelope, and no plaintext of any"): factory =>
        for
          _ <- store(factory).use(_.seed(author)(introduce(ada, "Ada Lovelace", phone = Some("+44 20 7946 0001"))))
          events <- stored(factory)
          data = events.map(_.data)
          name = data.flatMap(_.hcursor.downField("profile").downField("name").downField("$personal").focus)
        yield assertTrue(
          data.nonEmpty,
          !data.exists(_.noSpaces.contains("Lovelace")),
          !data.exists(_.noSpaces.contains("7946")),
          name.flatMap(_.asObject).map(_.keys.toSet) == List(Set("format", "subject", "nonce", "ciphertext")),
          name.flatMap(_.hcursor.downField("subject").focus) == List(Json.fromString("Member:ada")),
          name.flatMap(_.hcursor.downField("format").focus) == List(Json.fromInt(1))
        ),
      on("a decision reads personal values revealed, and shredded once their subject's key is destroyed"): factory =>
        store(factory).use: store =>
          for
            _ <- store.seed(author)(introduce(ada, "Ada Lovelace"), introduce(grace, "Grace Hopper"))
            before <- store.execute(greet)(Greet(ada), author)
            _ <- destroy(factory, ada)
            after <- store.execute(greet)(Greet(ada), author)
            other <- store.execute(greet)(Greet(grace), author)
          yield assertTrue(
            before.map(_.reply) == Right(Some(Revealed(ada, "Ada Lovelace"))),
            after.map(_.reply) == Right(Some(Shredded(ada))),
            other.map(_.reply) == Right(Some(Revealed(grace, "Grace Hopper")))
          ),
      on("an event that an automation set aside reads shredded at the next try, once its subject's key is destroyed"):
        factory =>
          Store[Task](greeting, factory).use: store =>
            for
              names <- Ref.make(List.empty[Option[String]])
              greeter = (name: Option[String]) =>
                names.update(_ :+ name) *> ZIO.fail(IllegalStateException("Hoarse")).when(name.isDefined).unit
              _ <- store.seed(author)(introduce(ada, "Ada"))
              _ <- store.settle((Greeter = greeter))
              _ <- destroy(factory, ada)
              _ <- TestClock.adjust(1.second)
              settled <- store.settle((Greeter = greeter))
              names <- names.get
            yield assertTrue(names == List(Some("Ada"), None), settled == Settled(Nil))
      ,
      on("an inline read model folds revealed values, fetching the keys of an append's batch at once"): factory =>
        for
          gets <- Ref.make(List.empty[Set[Tag]])
          counted = Backend.Factory(factory.keys.map(counting(_, gets)), factory.open)
          names <- store(counted).use: store =>
            store.seed(author)(introduce(ada, "Ada"), introduce(grace, "Grace"), introduce(linus, "Linus")) *>
              ZIO.foreach(List(ada, grace, linus))(store.get(Names, _))
          fetched <- gets.get
        yield assertTrue(
          names == List(Some(Revealed(ada, "Ada")), Some(Revealed(grace, "Grace")), Some(Revealed(linus, "Linus"))),
          fetched == List(Set(ada, grace, linus).map(member => Tag("Member", member.value)))
        ),
      on("an append that no inline read model folds reads no key"): factory =>
        for
          gets <- Ref.make(List.empty[Set[Tag]])
          counted = Backend.Factory(factory.keys.map(counting(_, gets)), factory.open)
          _ <- Store[Task](renaming, counted).use(_.seed(author)(introduce(ada, "Ada"), introduce(grace, "Grace")))
          fetched <- gets.get
          events <- stored(factory)
        yield assertTrue(events.size == 2, fetched.isEmpty),
      on("a read model built after a key is destroyed folds the subject's values shredded"): factory =>
        for
          _ <- store(factory).use(_.seed(author)(introduce(ada, "Ada"), introduce(grace, "Grace")))
          _ <- destroy(factory, ada)
          names <- Store[Task](rebuilt, factory).use(store => ZIO.foreach(List(ada, grace))(store.get(Renamed, _)))
        yield assertTrue(names == List(Some(Shredded(ada)), Some(Revealed(grace, "Grace")))),
      on("an upcaster sees a personal value revealed, or shredded once the key is destroyed"): factory =>
        val version1 = Json.obj(
          "member" -> Json.fromString("ada"),
          "name" -> Json.obj(
            "$personal" -> Json.obj("subject" -> Json.fromString("Member:ada"), "value" -> Json.fromString("Lovelace"))
          )
        )
        val old = Store.Stored("Renamed", 1, version1, Json.obj("member" -> Json.Null), UUID(0, 1), Instant.EPOCH)
        store(factory).use: store =>
          for
            seeded <- store.seed(List(old))
            before <- store.execute(greet)(Greet(ada), author)
            _ <- destroy(factory, ada)
            after <- store.execute(greet)(Greet(ada), author)
          yield assertTrue(
            seeded == Right(()),
            before.map(_.reply) == Right(Some(Revealed(ada, "Ms. Lovelace"))),
            after.map(_.reply) == Right(Some(Shredded(ada)))
          )
      ,
      on("a personal value of a subject its event isn't tagged with is a defect, and nothing is appended"): factory =>
        val foreign = introduced(Fixture.Introduced(ada, Fixture.Profile(Revealed(grace, "Grace Hopper"), None)))
        for
          refused <- store(factory).use(_.seed(author)(foreign)).exit
          events <- stored(factory)
        yield assertTrue(
          refused.causeOption.flatMap(_.failureOption) == Some(
            Defect.ForeignSubject("Introduced", Tag("Member", "grace"))
          ),
          events.isEmpty
        )
      ,
      on("writing a revealed value of an erased subject is a defect, and a shredded one is stored"): factory =>
        store(factory).use: store =>
          for
            _ <- destroy(factory, ada)
            refused <- store.seed(author)(introduce(ada, "Ada Lovelace")).exit
            _ <- store.seed(author)(introduced(Fixture.Introduced(ada, Fixture.Profile(Shredded(ada), None))))
            read <- store.execute(greet)(Greet(ada), author)
          yield assertTrue(
            refused.causeOption.flatMap(_.failureOption) == Some(Defect.Erased(Tag("Member", "ada"))),
            read.map(_.reply) == Right(Some(Shredded(ada)))
          ),
      on("a personal value of a subject with neither key nor tombstone is an error, never shredded"): factory =>
        val envelope = Json.obj(
          "$personal" -> Json.obj(
            "format" -> Json.fromInt(1),
            "subject" -> Json.fromString("Member:ada"),
            "nonce" -> Json.fromString("AAAAAAAAAAAAAAAA"),
            "ciphertext" -> Json.fromString("AAAAAAAAAAAAAAAAAAAAAAAA")
          )
        )
        val data = Json.obj(
          "member" -> Json.fromString("ada"),
          "profile" -> Json.obj("name" -> envelope, "phone" -> Json.Null)
        )
        val event = io.taig.grimm.store.NewEvent(
          UUID(0, 1),
          "Introduced",
          version = 1,
          List(Tag("Member", "ada")),
          data,
          Json.obj("member" -> Json.Null),
          Instant.EPOCH
        )
        for
          _ <- factory.backend.use(_.appending(_.insert(NonEmptyList.one(event), condition = None)))
          read <- store(factory).use(_.execute(greet)(Greet(ada), author)).exit
        yield assertTrue(read.causeOption.flatMap(_.failureOption) == Some(Defect.MissingKey(Tag("Member", "ada"))))
    )

  /** `keys`, recording the subjects of every batch it is asked to get. */
  def counting(keys: KeyStore[Task], gets: Ref[List[Set[Tag]]]): KeyStore[Task] = new KeyStore[Task]:
    override def createOrGet(subjects: Set[Tag]): Task[Map[Tag, Key]] = keys.createOrGet(subjects)
    override def get(subjects: Set[Tag]): Task[Map[Tag, KeyStore.Entry]] =
      gets.update(_ :+ subjects) *> keys.get(subjects)
    override def destroy(subject: Tag): Task[Unit] = keys.destroy(subject)

/** Members who introduce themselves to the library, all of what they tell it personal. */
object Members:
  import Fixture.{Author, Introduced, MemberId, Profile, given}
  import io.taig.otter.component.JsonComponent.*

  export Fixture.{introduced, Member}

  val author: Author = Author(member = None)
  val ada: MemberId = MemberId("ada")
  val grace: MemberId = MemberId("grace")
  val linus: MemberId = MemberId("linus")

  def introduce(member: MemberId, name: String, phone: Option[String] = None): io.taig.grimm.Emitted["Introduced"] =
    introduced(Introduced(member, Profile(Revealed(member, name), phone.map(Revealed(member, _)))))

  final case class Rename(member: MemberId, name: Personal[MemberId, String])

  /** A rename as it was first written: the surname alone, which the upcaster titles. */
  val renamed = event("Renamed", version = 2)(
    (field("member", Fixture.memberId) :* field("name", personal(Member, string))).to[Rename]
  ).tags(event => Member.of(event.member))
    .upcastFrom(1, (field("member", Fixture.memberId) :* field("name", personal(Member, string))).to[Rename]):
      version1 => version1.copy(name = version1.name.map(surname => s"Ms. $surname"))

  val events = Events(introduced, renamed)

  /** Each member's name, as they last gave it. */
  val Named = projection("Named", by = Member)(Option.empty[Personal[MemberId, String]])
    .on(introduced)((_, event) => Some(event.data.profile.name))
    .on(renamed)((_, event) => Some(event.data.name))

  val name: io.taig.otter.Json[Option[Personal[MemberId, String]]] = personal(Member, string).nullable

  val Names = readModel(Named, name, version = 1, Inline)

  /** The same names, in a version built later, from every event at once. */
  val Renamed = readModel(Named, name, version = 2, Inline)

  final case class Greet(member: MemberId)

  /** Replies with the member's name, as a decision reads it. */
  val greet = command[Greet]("Greet")
    .reads(input => (named = Named.of(input.member)))
    .decide((_, state, _, _) => Right(Accept(Nil, state.named)))

  val model = EventModel("Members")(events, constraints = EmptyTuple, commands = greet, readModels = Names)

  /** Somebody at the door who greets members by their names, if they still have one. */
  val Greeter = port("Greeter", request = string.nullable)

  val greetEveryone = automation("GreetEveryone")
    .triggeredBy(introduced)
    .calls(Greeter)((event, _) => Some(event.data.profile.name.revealed))

  val greeting = EventModel("Members")(events, EmptyTuple, greet, Names, greetEveryone)

  /** Each member's name, as they last renamed themselves, which no introduction folds into. */
  val Renames = readModel(
    projection("Renames", by = Member)(Option.empty[Personal[MemberId, String]])
      .on(renamed)((_, event) => Some(event.data.name)),
    name,
    version = 1,
    Inline
  )

  val renaming = EventModel("Members")(events, constraints = EmptyTuple, commands = greet, readModels = Renames)

  val rebuilt = EventModel("Members")(events, constraints = EmptyTuple, commands = greet, readModels = Renamed)
