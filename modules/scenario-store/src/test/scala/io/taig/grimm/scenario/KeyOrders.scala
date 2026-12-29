package io.taig.grimm.scenario

import cats.data.NonEmptyList
import io.circe.syntax.*
import io.taig.grimm.Accept
import io.taig.grimm.Async
import io.taig.grimm.Equal
import io.taig.grimm.EventModel
import io.taig.grimm.Events
import io.taig.grimm.Inline
import io.taig.grimm.Metadata
import io.taig.grimm.NormalForm
import io.taig.grimm.Personal
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Position
import io.taig.grimm.Query
import io.taig.grimm.ReadModel
import io.taig.grimm.command
import io.taig.grimm.event
import io.taig.grimm.metadata
import io.taig.grimm.personal
import io.taig.grimm.projection
import io.taig.grimm.readModel
import io.taig.grimm.store.Store
import io.taig.grimm.subject
import io.taig.grimm.tagType
import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*
import zio.ZIO
import zio.interop.catz.*
import zio.test.Spec
import zio.test.assertTrue
import zio.test.suite
import zio.test.test

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.UUID

/** The keys of an object come back in one order from every store, whatever order they were written in, wherever a
  * schema that keeps their order reads them: in an event, its metadata and a row, and in every fold (ADR 0040).
  */
object KeyOrders:
  type Entries = List[(String, String)]

  /** What an `item` lists: its `entries`, those `nested` in an object of their own, and the `secret` ones of its owner.
    */
  final case class Listed(
      item: String,
      entries: Entries,
      nested: List[(String, Entries)],
      owner: String,
      secret: Personal[String, Entries]
  )

  /** The entries of an item's last event, and the first key each event after the first one found in the row. */
  final case class Listing(entries: Entries, secret: Entries, firsts: List[String])

  /** Reads and writes an object's keys in the order they are in. Typed by otter, since a record of two fields of the
    * widened `Json[Entries]` crashes the compiler.
    */
  val entries = dictionary.list(string)

  /** Entries as the text of their keys, in their order, which tells two orders apart where JSON doesn't. */
  val keys: Json.Primitive.Text[Entries] =
    codec("keys", text => Right(text.split(',').toList.map(_ -> "")), _.map(_._1).mkString(","))

  given Metadata[Entries] = metadata(entries)

  val Item = tagType("Item", string)

  val Owner = subject("Owner", string)

  val listing: Json.Record[Listed] =
    (field("item", string) :*
      field("entries", entries) :*
      field("nested", dictionary.list(entries)) :*
      field("owner", string) :*
      field("secret", personal(Owner, entries))).to[Listed]

  val listed = event("Listed")(listing).tags(event => (Item.of(event.item), Owner.of(event.owner)))

  val state: Json.Record[Listing] =
    (field("entries", entries) :* field("secret", entries) :* field("firsts", collection.list(string))).to[Listing]

  def fold(state: Listing, data: Listed): Listing =
    Listing(data.entries, data.secret.revealed.getOrElse(Nil), state.firsts ++ state.entries.headOption.map(_._1))

  val Appended = projection("Appended", by = Item)(Listing(Nil, Nil, Nil))
    .on(listed)((state, event) => fold(state, event.data))

  object AppendedListings extends ReadModel(Appended, state, version = 1, Inline):
    val byKeys = lookup(state => Equal(state.entries, keys)).list

  val CaughtUp = projection("CaughtUp", by = Item)(Listing(Nil, Nil, Nil))
    .on(listed)((state, event) => fold(state, event.data))

  val CaughtUpListings = readModel(CaughtUp, state, version = 1, Async)

  val list = command[Listed]("List")
    .emits(listed)
    .decide((input, _, _, _) => Right(Accept(List(listed(input)), ())))

  /** Answers with the keys an item listed last, in the order a decision reads them in. */
  val recall = command[String]("Recall")
    .reads(item => (appended = Appended.of(item)))
    .decide((_, state, _, _) => Right(Accept(Nil, state.appended.entries)))
    .schemas(input = string, reply = keys)

  val model = EventModel("KeyOrders")(
    Events(listed),
    constraints = EmptyTuple,
    commands = (list, recall),
    readModels = (AppendedListings, CaughtUpListings)
  )

  val written: Entries = List("bb" -> "1", "a" -> "2", "ä" -> "3", "ccc" -> "4", "" -> "5", "B" -> "6")

  /** Shorter keys first, counted in the bytes of UTF-8, and those of one length by their bytes. */
  val ordered: Entries = List("" -> "5", "B" -> "6", "a" -> "2", "bb" -> "1", "ä" -> "3", "ccc" -> "4")

  def plain(item: String, entries: Entries): Listed =
    Listed(item, entries, List("outer" -> entries, "o" -> entries), "ada", Revealed("ada", entries))

  def apply(database: Conformance.Database): Spec[Any, Throwable] =
    suite("The keys of an object come back in one order")(
      test("from an append, a read, a decision, a fold as it is appended, a catch-up and a rebuild"):
        Conformance.deployed(database, model): (store, backend, commits) =>
          val items = List("a", "b")
          // As a scenario holds it, with its fields in an order of their own as well
          val scenarios = Store.Stored(
            "Listed",
            version = 1,
            io.circe.Json.obj(
              "secret" -> io.circe.Json
                .obj(Personal.Field -> io.circe.Json.obj("value" -> json(written), "subject" -> "Owner:ada".asJson)),
              "owner" -> "ada".asJson,
              "nested" -> io.circe.Json.obj("outer" -> json(written), "o" -> json(written)),
              "item" -> "b".asJson,
              "entries" -> json(written)
            ),
            json(written),
            UUID(0, 1),
            Instant.EPOCH
          )
          for
            accepted <- store.execute(list)(plain("a", written), written)
            _ <- store.seed(written)(listed(plain("a", written.reverse)))
            _ <- store.seed(List(scenarios))
            _ <- store.seed(written)(listed(plain("b", written)))
            _ <- store.settle
            head <- backend.head
            read <- backend.read(Query.All, Position.start, head).compile.toList
            recalled <- ZIO.foreach(items)(store.execute(recall)(_, Nil))
            appended <- ZIO.foreach(items)(store.get(AppendedListings, _))
            caughtUp <- ZIO.foreach(items)(store.get(CaughtUpListings, _))
            found <- store.lookup(AppendedListings.byKeys)(ordered)
            _ <- ZIO.foreachDiscard(Store.readModels(model))(commits.rebuild(_, NonEmptyList.of(List("a"), List("b"))))
            rebuilt <- ZIO.foreach(items)(store.get(AppendedListings, _))
          yield
            val envelopes = accepted.toOption.toList.flatMap(_.events)
            val nested = List("o" -> ordered, "outer" -> ordered)
            assertTrue(
              envelopes.map(_.data) == List(Listed("a", ordered, nested, "ada", Revealed("ada", ordered))),
              envelopes.map(_.metadata) == List(ordered),
              read.map(event => event.data.hcursor.downField("entries").keys.map(_.toList)) ==
                List.fill(4)(Some(ordered.map(_._1))),
              // Everything a store holds is in this order, an encrypted value's envelope included
              read.flatMap(event => List(event.data, event.metadata)).forall(json => same(json, NormalForm(json))),
              recalled.map(_.map(_.reply)) == List(Right(ordered), Right(ordered)),
              appended == List.fill(2)(Listing(ordered, ordered, firsts = List(""))),
              caughtUp == appended,
              rebuilt == appended,
              // The lookup compares what the row answers with
              found.map(_.key) == items
            )
      ,
      test("whatever the keys are"):
        Conformance.deployed(database, model): (store, backend, _) =>
          val characters = List("\u0001", "a", "Z", "ä", "\uffff", "\ud83d\ude00")
          val keys = List(1, 2, 3)
            .scanLeft(List(""))((shorter, _) => shorter.flatMap(key => characters.map(key + _)))
            .flatten
          val shorter = Ordering.by[List[Int], Int](_.size).orElse(Ordering.Implicits.seqOrdering[List, Int])
          val expected =
            keys.sorted(using shorter.on(_.getBytes(StandardCharsets.UTF_8).toList.map(_ & 0xff))).map(_ -> "")
          for
            _ <- store.seed(Nil)(listed(plain("a", keys.sortBy(_.hashCode).map(_ -> ""))))
            head <- backend.head
            read <- backend.read(Query.All, Position.start, head).compile.toList
            appended <- store.get(AppendedListings, "a")
          yield assertTrue(
            read.map(_.data.hcursor.downField("entries").as[io.circe.JsonObject].map(_.keys.toList)) ==
              List(Right(expected.map(_._1))),
            appended.entries == expected
          )
      ,
      test("in a scenario, whichever runner runs it"):
        val recalling = scenario(recall, "The keys that an item listed last")
          .givenEvents(listed(plain("a", written)))
          .when("a", written)
          .thenAccepted(Nil, ordered)
        StoreRunner(model, Conformance.store(database, model))
          .run(recalling)
          .map(result => assertTrue(result == Result.Passed, Pure(model).run(recalling) == Result.Passed))
    )

  private def json(entries: Entries): io.circe.Json =
    io.circe.Json.fromFields(entries.map((key, value) => key -> value.asJson))

  /** Whether `left` and `right` are the same down to the order of their keys, which JSON's own equality leaves out. */
  private def same(left: io.circe.Json, right: io.circe.Json): Boolean = left.noSpaces == right.noSpaces
