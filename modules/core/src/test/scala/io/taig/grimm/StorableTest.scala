package io.taig.grimm

import io.circe.Json
import io.circe.JsonNumber
import zio.test.*

import java.nio.charset.StandardCharsets

/** What no store holds, and what every store does. */
object StorableTest extends ZIOSpecDefault:
  val high: Char = Character.MIN_HIGH_SURROGATE

  val low: Char = Character.MIN_LOW_SURROGATE

  /** Whether `text` is the same once it was written in UTF-8, which half of a surrogate pair isn't. */
  def written(text: String): Boolean =
    String(text.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8) == text

  /** The JSON number written as `text`. */
  def number(text: String): Json = JsonNumber.fromString(text).fold(Json.Null)(Json.fromJsonNumber)

  /** `json` at every kind of place in a document. */
  def placed(json: Json): List[Json] = List(
    json,
    Json.arr(Json.Null, json),
    Json.obj("first" -> Json.True, "second" -> json),
    Json.obj("nested" -> Json.arr(Json.obj("value" -> json)))
  )

  override val spec: Spec[TestEnvironment, Any] = suite("StorableTest")(
    test("a text is held if it has no U+0000 and UTF-8 can write it"):
      check(Gen.stringBounded(0, 6)(Gen.elements('a', '\u0000', '\u0001', '\uffff', high, low))): text =>
        assertTrue(Storable.text(text) == Right(text) == (written(text) && !text.contains('\u0000')))
    ,
    test("a text that isn't held is refused wherever it is in a document, an object's key included"):
      val texts = List("\u0000", "a\u0000b", s"$high", s"$low", s"a$high", s"$low$high", s"$high$high$low")
      assertTrue(
        texts.flatMap(text => placed(Json.fromString(text))).forall(Storable.json(_).isLeft),
        texts.flatMap(text => placed(Json.obj(text -> Json.Null))).forall(Storable.json(_).isLeft)
      )
    ,
    test("a number is held with up to 131072 digits before the decimal point and 16383 after it, as it is written"):
      val held = List(
        "0",
        "-1",
        "1.50",
        "9.99e131071",
        "-9.99e131071",
        "1e-16383",
        "9" * 131072 + "." + "9" * 16383,
        "1." + "0" * 16383,
        "0e131071"
      )
      val beyond = List(
        "1e131072",
        "-1e131072",
        "9" * 131073,
        "1e-16384",
        "0e-16384",
        "1." + "0" * 16384,
        "1e2147483647",
        "1e-2147483647",
        "1e99999999999999999999",
        "1e-99999999999999999999"
      )
      assertTrue(
        held.flatMap(text => placed(number(text))).forall(json => Storable.json(json) == Right(json)),
        beyond.flatMap(text => placed(number(text))).forall(Storable.json(_).isLeft)
      )
    ,
    test("what isn't held is named without quoting it"):
      val refused = List(Json.fromString("Lovelace\u0000"), Json.fromString(s"Lovelace$high"), number("4711e131072"))
      val named = refused.flatMap(Storable.json(_).left.toOption)
      assertTrue(
        named.size == refused.size,
        named.forall(held => !held.contains("Lovelace") && !held.contains("4711"))
      )
  )
