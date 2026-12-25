package io.taig.grimm

import zio.test.*

import java.time.Instant

/** What a cursor prints and reads back. */
object CursorTest extends ZIOSpecDefault:
  /** Whether `cursor`, printed, reads back. */
  def reads(cursor: Cursor): Boolean = Cursor.parse(cursor.print).contains(cursor)

  /** Whether `cursor`, printed, doesn't read. */
  def refused(cursor: Cursor): Boolean = Cursor.parse(cursor.print).isEmpty

  /** A cursor whose ordering's value is the number `number`. */
  def at(number: String): Cursor = Cursor(List(Some(Cursor.Value.Number(BigDecimal(number)))), List("a"))

  /** Text a store holds: any but the one that holds U+0000, or half a surrogate pair, which isn't text in UTF-8. */
  val text: Gen[Any, String] =
    Gen.stringBounded(0, 8)(Gen.unicodeChar.filter(char => char != '\u0000' && !char.isSurrogate))

  val value: Gen[Any, Cursor.Value] = Gen.oneOf(
    text.map(Cursor.Value.Text(_)),
    Gen.bigDecimal(BigDecimal(-1e30), BigDecimal(1e30)).map(Cursor.Value.Number(_)),
    Gen.boolean.map(Cursor.Value.Boolean(_)),
    Gen
      .instant(Instant.parse("0001-01-01T00:00:00Z"), Instant.parse("9999-12-31T23:59:59.999999Z"))
      .map(Cursor.Value.Instant(_)),
    (Gen.double(-90, 90) <*> Gen.double(-180, 180)).map((latitude, longitude) =>
      Cursor.Value.Point(Point(latitude, longitude))
    )
  )

  override val spec: Spec[TestEnvironment, Any] = suite("CursorTest")(
    test("every cursor at a row a store holds reads back as it was printed"):
      check(Gen.listOfBounded(0, 3)(Gen.option(value)), Gen.listOfBounded(0, 3)(text)): (orderings, key) =>
        assertTrue(reads(Cursor(orderings, key)))
    ,
    test("a cursor prints as text that a URL holds as it is"):
      check(Gen.listOfBounded(0, 3)(Gen.option(value)), Gen.listOfBounded(0, 3)(text)): (orderings, key) =>
        assertTrue(Cursor(orderings, key).print.matches("[A-Za-z0-9._~-]*"))
    ,
    test("text that no cursor prints doesn't read"):
      val cursor = Cursor(List(None, Some(Cursor.Value.Text("a"))), List("b", "c"))
      val printed = cursor.print.split('.').toList
      assertTrue(
        printed.size == 4,
        // A key before an ordering's value
        Cursor.parse(printed.reverse.mkString(".")).isEmpty,
        Cursor.parse(printed.mkString("", ".", ".")).isEmpty,
        Cursor.parse(printed.mkString(".", ".", "")).isEmpty,
        Cursor.parse("a").isEmpty,
        Cursor.parse("%").isEmpty
      )
    ,
    test("a cursor at a point reads back as it was printed"):
      assertTrue(reads(Cursor(List(Some(Cursor.Value.Point(Point(52.390569, -0.1)))), List("a"))))
    ,
    test("a cursor at a point that isn't finite doesn't read, since no row is there"):
      val points = List(Point(Double.NaN, 0), Point(0, Double.PositiveInfinity), Point(Double.NegativeInfinity, 0))
      assertTrue(points.forall(point => refused(Cursor(List(Some(Cursor.Value.Point(point))), List("a")))))
    ,
    test("a cursor whose ordering's value or whose key holds U+0000 doesn't read, since no text in Postgres does"):
      val texts = List("\u0000", "a\u0000", "\u0000a", "a\u0000b")
      assertTrue(
        texts.forall(text => refused(Cursor(List(Some(Cursor.Value.Text(text))), List("a")))),
        texts.forall(text => refused(Cursor(List(None, Some(Cursor.Value.Text(text))), List("a")))),
        texts.forall(text => refused(Cursor(Nil, List(text)))),
        texts.forall(text => refused(Cursor(List(None), List("a", text)))),
        texts.forall(text => refused(Cursor(List(Some(Cursor.Value.Boolean(true))), List(text, "a"))))
      )
    ,
    test("a cursor at a number with more digits than Postgres holds doesn't read"):
      val held = List("9.99e131071", "-9.99e131071", "1e-16383", "-1e-16383", "0", "0.00", "1.50")
      val beyond = List("1e131072", "-1e131072", "1e-16384", "0e-16384", "1e2147483647", "1e-2147483647")
      assertTrue(held.forall(number => reads(at(number))), beyond.forall(number => refused(at(number))))
  )
