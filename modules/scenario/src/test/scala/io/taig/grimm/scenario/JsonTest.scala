package io.taig.grimm.scenario

import io.circe.ACursor
import io.circe.Json
import io.taig.grimm
import io.taig.grimm.Fixture.{*, given}
import io.taig.grimm.scenario.LibraryScenarios.*
import io.taig.otter.JsonCirce
import zio.test.*

import scala.collection.immutable.SortedMap

object JsonTest extends ZIOSpecDefault:
  def encode(scenario: Scenario): Json = JsonCirce.encoder(Scenario.schema)(scenario)

  def decode(json: Json): Either[String, Scenario] = Scenario.decoder(library).decodeJson(json).left.map(_.message)

  val full: Scenario = scenario(borrow, "A full shelf lends nothing")
    .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)))
    .when(Borrow(alice, BookId("1"), front), librarian, supplied)
    .thenRejected(ShelfFull)

  val lent: Scenario = scenario(borrow, "A member borrows from a shelf with room")
    .givenEvents(shelfBuilt(ShelfBuilt(front, capacity = 1)))
    .when(Borrow(alice, BookId("1"), front), librarian, supplied)
    .thenAccepted(List(borrowed(Borrowed(alice, BookId("1"), Location(front)))), loanId)

  /** `scenario`'s JSON, with the value `at` points to replaced by `value`. */
  def changed(scenario: Scenario)(at: ACursor => ACursor, value: Json): Json =
    at(encode(scenario).hcursor).set(value).top.getOrElse(Json.Null)

  override val spec: Spec[TestEnvironment, Any] = suite("JsonTest")(
    test("the library's scenarios survive a JSON round trip"):
      assertTrue(LibraryScenarios.all.map(scenario => decode(encode(scenario))) == LibraryScenarios.all.map(Right(_)))
    ,
    test("a constraint's rejection is written with its value and holder, a value of several tag types keyed by each"):
      val lockers = Scenario.decoder(io.taig.grimm.Lockers.model)
      val written = LockerScenarios.commands.map(JsonCirce.encoder(Scenario.schema)(_))
      assertTrue(
        written.map(lockers.decodeJson) == LockerScenarios.commands.map(Right(_)),
        written.last.hcursor.downField("then").focus == Some(
          Json.obj(
            "outcome" -> Json.fromString("rejected"),
            "rejection" -> Json.fromString("LabelTaken"),
            "data" -> Json.obj(
              "value" -> Json.obj("Label" -> Json.fromString("A1"), "Shelf" -> Json.fromString("front")),
              "holder" -> Json.fromString("1")
            )
          )
        )
      )
    ,
    test("the rejection of a bare tag type's value is written with its holder alone"):
      val staff = Scenario.decoder(io.taig.grimm.Staff.model)
      val written = StaffScenarios.commands.map(JsonCirce.encoder(Scenario.schema)(_))
      assertTrue(
        written.map(staff.decodeJson) == StaffScenarios.commands.map(Right(_)),
        written.head.hcursor.downField("then").focus == Some(
          Json.obj(
            "outcome" -> Json.fromString("rejected"),
            "rejection" -> Json.fromString("LastLibrarian"),
            "data" -> Json.obj("holder" -> Json.fromString("alice"))
          )
        )
      )
    ,
    test("a scenario is written as event type names, versions and JSON, tagged with its kind"):
      val author = Json.obj("member" -> Json.fromString("librarian"))
      assertTrue(
        encode(full) == Json.obj(
          "kind" -> Json.fromString("command"),
          "command" -> Json.fromString("Borrow"),
          "title" -> Json.fromString("A full shelf lends nothing"),
          "given" -> Json.arr(
            Json.obj(
              "type" -> Json.fromString("ShelfBuilt"),
              "version" -> Json.fromInt(3),
              "data" -> Json.obj("shelf" -> Json.fromString("front"), "capacity" -> Json.fromInt(1)),
              "metadata" -> author,
              "id" -> Json.fromString("00000000-0000-0000-0000-000000000001"),
              "recorded" -> Json.fromString("1970-01-01T00:00:00Z")
            )
          ),
          "when" -> Json.obj(
            "input" -> Json.obj(
              "member" -> Json.fromString("alice"),
              "book" -> Json.fromString("1"),
              "shelf" -> Json.fromString("front")
            ),
            "metadata" -> author,
            "supplied" -> Json.obj(
              "loan" -> Json.fromString("00000000-0000-0000-0000-00000000000a"),
              "now" -> Json.fromString("1970-01-01T00:00:00Z")
            )
          ),
          "then" -> Json.obj("outcome" -> Json.fromString("rejected"), "rejection" -> Json.fromString("ShelfFull"))
        )
      )
    ,
    test("a decode scenario is written as the stored event and the current data, tagged with its kind"):
      val stored = Json.obj("shelf" -> Json.fromString("front"), "places" -> Json.fromInt(5))
      val shelf = scenario(shelfBuilt, "A version 2 shelf's places are its capacity")
        .givenStored(version = 2, stored, librarian)
        .thenDecodes(ShelfBuilt(front, capacity = 5))
      assertTrue(
        encode(shelf) == Json.obj(
          "kind" -> Json.fromString("decode"),
          "title" -> Json.fromString("A version 2 shelf's places are its capacity"),
          "given" -> Json.obj(
            "type" -> Json.fromString("ShelfBuilt"),
            "version" -> Json.fromInt(2),
            "data" -> stored,
            "metadata" -> Json.obj("member" -> Json.fromString("librarian")),
            "id" -> Json.fromString("00000000-0000-0000-0000-000000000001"),
            "recorded" -> Json.fromString("1970-01-01T00:00:00Z")
          ),
          "then" -> Json.obj("shelf" -> Json.fromString("front"), "capacity" -> Json.fromInt(5))
        ),
        shelf.element == "eventType:ShelfBuilt",
        decode(changed(shelf)(_.downField("given").downField("version"), Json.fromInt(4))) ==
          Left("ShelfBuilt has no version 4, only 1 to 3")
      )
    ,
    test("the reaction scenarios survive a JSON round trip, read against the model that declares the automations"):
      val reactions = NoticingScenarios.reactions
      val decoder = Scenario.decoder(io.taig.grimm.Noticing.model)
      assertTrue(
        reactions.map(scenario => decoder.decodeJson(encode(scenario))) == reactions.map(Right(_)),
        reactions.map(encode).forall(decode(_).isLeft)
      )
    ,
    test("a reaction scenario is written as the trigger and the supplied values, and a skip as its outcome alone"):
      val skipped = NoticingScenarios.reactions(1)
      val json = encode(skipped)
      assertTrue(
        json.hcursor.get[String]("kind") == Right("reaction"),
        json.hcursor.get[String]("automation") == Right("NoticeLoans"),
        json.hcursor.downField("when").downField("event").get[String]("type") == Right("Borrowed"),
        json.hcursor.downField("when").downField("event").get[String]("id") ==
          Right("00000000-0000-0000-0000-000000000002"),
        json.hcursor.downField("when").downField("supplied").get[String]("id") ==
          Right("00000000-0000-0000-0000-0000000000b1"),
        json.hcursor.downField("then").focus == Some(Json.obj("outcome" -> Json.fromString("skipped"))),
        skipped.element == "automation:NoticeLoans"
      )
    ,
    test(
      "the reaction scenarios of automations that call a port survive a JSON round trip, their port tables included"
    ):
      val rings = NoticingScenarios.rings
      val decoder = Scenario.decoder(io.taig.grimm.Noticing.bells)
      assertTrue(rings.map(scenario => decoder.decodeJson(encode(scenario))) == rings.map(Right(_)))
    ,
    test("a port table is written as requests and responses, and the request made as part of the outcome"):
      val issued = NoticingScenarios.rings(2)
      val json = encode(issued)
      assertTrue(
        json.hcursor.downField("when").get[List[Json]]("portTable") ==
          Right(List(Json.obj("request" -> Json.fromString("1"), "response" -> Json.obj()))),
        json.hcursor.downField("then").get[String]("outcome") == Right("issued"),
        json.hcursor.downField("then").get[String]("request") == Right("1"),
        encode(NoticingScenarios.rings.head).hcursor.downField("then").focus ==
          Some(Json.obj("outcome" -> Json.fromString("called"), "request" -> Json.fromString("1")))
      )
    ,
    test("the scenarios of jobs survive a JSON round trip, read against the model that declares the jobs"):
      val jobs: List[Scenario] = WishingScenarios.attempts ++ WishingScenarios.givingUp
      val decoder = Scenario.decoder(io.taig.grimm.Wishing.model)
      assertTrue(
        jobs.map(scenario => decoder.decodeJson(encode(scenario))) == jobs.map(Right(_)),
        jobs.map(encode).forall(decode(_).isLeft)
      )
    ,
    test(
      "a job's scenario is written as the row's key, the time and the supplied values, with the port table beside it"
    ):
      val attempt = encode(WishingScenarios.orders.head).hcursor
      val givingUp = encode(WishingScenarios.givingUp.head).hcursor
      val id = Json.fromString("00000000-0000-0000-0000-0000000000c1")
      val noon = Json.fromString("2026-03-04T12:00:00Z")
      assertTrue(
        attempt.keys.map(_.toList) == Some(List("kind", "job", "title", "given", "when", "portTable", "then")),
        attempt.get[String]("kind") == Right("attempt"),
        attempt.get[String]("job") == Right("OrderBooks"),
        attempt.downField("when").focus == Some(
          Json.obj("key" -> Json.arr(Json.fromString("1")), "at" -> noon, "supplied" -> Json.obj("id" -> id))
        ),
        attempt.get[List[Json]]("portTable") ==
          Right(List(Json.obj("request" -> Json.fromString("1"), "response" -> Json.fromInt(7)))),
        givingUp.keys.map(_.toList) == Some(List("kind", "job", "title", "given", "when", "then")),
        givingUp.get[String]("kind") == Right("givingUp"),
        givingUp.downField("when").focus == Some(
          Json.obj(
            "key" -> Json.arr(Json.fromString("1")),
            "at" -> noon,
            "supplied" -> Json.obj("id" -> id, "now" -> noon)
          )
        ),
        WishingScenarios.orders.head.element == "job:OrderBooks",
        WishingScenarios.givingUp.head.element == "job:OrderBooks"
      )
    ,
    test("decoding refuses what a job can't reach, and says why"):
      val decoder = Scenario.decoder(io.taig.grimm.Wishing.model)
      def refused(scenario: Scenario, outcome: Json): Either[String, Scenario] =
        decoder.decodeJson(changed(scenario)(_.downField("then"), outcome)).left.map(_.message)
      val called = Json.obj("outcome" -> Json.fromString("called"), "request" -> Json.fromString("1"))
      assertTrue(
        refused(WishingScenarios.orders.head, called) == Left("OrderBooks issues Order after it calls its port"),
        refused(WishingScenarios.givingUp.head, called) ==
          Left("OrderBooks gives a row up without calling a port")
      )
    ,
    test("a rejection whose data is JSON null survives the round trip"):
      val nothing = Scenario.Command(
        "Borrow",
        "Rejected with null",
        history = Nil,
        When(Json.obj(), Json.obj(), supplied = SortedMap.empty),
        Outcome.Rejected("TooManyLoans", Some(Json.Null))
      )
      assertTrue(decode(encode(nothing)) == Right(nothing))
    ,
    test("decoding refuses a scenario of a command that isn't given its schemas"):
      val unwritten = grimm.command[Borrow]("Borrow").decide((_, _, _, _) => Right(grimm.Accept(Nil, ())))
      val model = grimm.EventModel("Library")(events, commands = unwritten)
      assertTrue(
        Scenario.decoder(model).decodeJson(encode(lent)).left.map(_.message) ==
          Left("Borrow isn't given the schemas of its input and its reply, so it has no scenarios")
      )
    ,
    test("decoding refuses a name the event model doesn't know"):
      assertTrue(
        decode(changed(full)(_.downField("command"), Json.fromString("Burn"))) ==
          Left("The event model Library has no command Burn"),
        decode(changed(full)(_.downField("given").downN(0).downField("type"), Json.fromString("Burned"))) ==
          Left("Unknown event type Burned"),
        decode(changed(full)(_.downField("given").downN(0).downField("version"), Json.fromInt(4))) ==
          Left("ShelfBuilt has no version 4, only 1 to 3"),
        decode(
          encode(full).deepMerge(Json.obj("when" -> Json.obj("supplied" -> Json.obj("later" -> Json.Null))))
        ) == Left("Borrow is supplied no later"),
        decode(changed(full)(_.downField("then").downField("rejection"), Json.fromString("Banned"))) ==
          Left("Borrow has no rejection Banned"),
        decode(
          changed(lent)(
            _.downField("then").downField("events").downN(0).downField("type"),
            Json.fromString("Joined")
          )
        ) == Left("Borrow doesn't emit Joined")
      )
  )
