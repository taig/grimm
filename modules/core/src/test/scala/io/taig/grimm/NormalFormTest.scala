package io.taig.grimm

import io.circe.Json
import zio.test.*

import java.nio.charset.StandardCharsets

/** The form every store keeps JSON in: the order of an object's keys, and how a number is written. */
object NormalFormTest extends ZIOSpecDefault:
  /** Numbers as they are written, each with the form Postgres keeps it in. */
  val forms: List[(String, String)] = List(
    "0" -> "0",
    "-0" -> "0",
    "-0.0" -> "0.0",
    "0.00" -> "0.00",
    "-0E-3" -> "0.000",
    "0e5" -> "0",
    "-0e131071" -> "0",
    "1" -> "1",
    "-1" -> "-1",
    "1.0" -> "1.0",
    "1.50" -> "1.50",
    "-0.50" -> "-0.50",
    "1E+2" -> "100",
    "1.00e1" -> "10.0",
    "1.0E7" -> "10000000",
    "-12.345e1" -> "-123.45",
    "1E-7" -> "0.0000001",
    "1.0E-4" -> "0.00010",
    "9223372036854775807" -> "9223372036854775807",
    "-9223372036854775809" -> "-9223372036854775809",
    "123456789012345678901234567890.123456789000" -> "123456789012345678901234567890.123456789000",
    "1.7976931348623157E308" -> ("17976931348623157" + "0" * 292),
    "4.9E-324" -> ("0." + "0" * 323 + "49"),
    "9.99e13107" -> ("999" + "0" * 13105),
    "1e-16383" -> ("0." + "0" * 16382 + "1")
  )

  /** The bytes of `text` in UTF-8, each from 0 to 255. */
  def bytes(text: String): List[Int] = text.getBytes(StandardCharsets.UTF_8).toList.map(_ & 0xff)

  /** The keys of every object in `json`, the outer ones first. */
  def keys(json: Json): List[List[String]] = json.arrayOrObject(
    Nil,
    _.toList.flatMap(keys),
    fields => fields.keys.toList :: fields.values.toList.flatMap(keys)
  )

  override val spec: Spec[TestEnvironment, Any] = suite("NormalFormTest")(
    test("shorter keys come first, counted in the bytes of UTF-8, and those of one length by their bytes"):
      val texts = Gen
        .listOfBounded(0, 3)(Gen.elements("a", "Z", "\u0001", "ä", "\uffff", "\ud83d\ude00"))
        .map(_.mkString)
      check(Gen.listOf(texts)): texts =>
        val ordered = keys(NormalForm(Json.fromFields(texts.map(_ -> Json.Null)))).flatten
        val order = Ordering.by[List[Int], Int](_.size).orElse(Ordering.Implicits.seqOrdering[List, Int]).on(bytes)
        assertTrue(ordered == texts.distinct.sorted(using order))
    ,
    test("every object is ordered, however deep it is, and nothing else changes"):
      val inner = Json.obj("bb" -> Json.fromInt(1), "a" -> Json.fromString("text"))
      val json = Json.obj("list" -> Json.arr(inner, Json.fromInt(3), Json.fromInt(2)), "one" -> inner)
      val ordered = NormalForm(json)
      assertTrue(
        keys(ordered) == List(List("one", "list"), List("a", "bb"), List("a", "bb")),
        // Two objects are equal whatever the order of their keys
        ordered == json,
        NormalForm(ordered).noSpaces == ordered.noSpaces
      )
    ,
    test("a number is written in plain digits, a zero without a sign, and keeps the zeros after its decimal point"):
      // Named instead of compared, since the diff of two texts of many thousand digits doesn't fit into memory
      val differing = forms.filter((written, form) =>
        StorableTest.placed(StorableTest.number(written)).map(NormalForm(_).noSpaces) !=
          StorableTest.placed(StorableTest.number(form)).map(_.noSpaces)
      )
      val changing = forms.filter((_, form) => NormalForm(StorableTest.number(form)).noSpaces != form)
      assertTrue(differing.map(_._1) == Nil, changing.map(_._1) == Nil)
    ,
    test("a number converts to the same whatever it was made from"):
      val zeros =
        List(Json.fromBigDecimal(BigDecimal("0.00")), StorableTest.number("0.00"), StorableTest.number("-0.00"))
      val hundreds = List(
        Json.fromInt(100),
        Json.fromBigDecimal(BigDecimal("1E+2")),
        StorableTest.number("1e2"),
        StorableTest.number("1.00E2")
      )
      def scales(numbers: List[Json]) = numbers.flatMap(NormalForm(_).asNumber).flatMap(_.toBigDecimal).map(_.scale)
      assertTrue(scales(zeros) == List(0, 0, 0), scales(hundreds) == List(0, 0, 0, 0))
    ,
    test("a decimal keeps its value, and its scale unless that is negative"):
      check(Gen.bigInt(BigInt(-10).pow(40), BigInt(10).pow(40)), Gen.int(-400, 400)): (unscaled, scale) =>
        val decimal = BigDecimal(unscaled, scale)
        val kept = NormalForm(Json.fromBigDecimal(decimal)).asNumber.flatMap(_.toBigDecimal)
        assertTrue(kept.contains(decimal), kept.forall(kept => kept.signum == 0 || kept.scale == scale.max(0)))
    ,
    test("a double keeps its value, but for the sign of a zero"):
      val doubles = Gen.oneOf(
        Gen.long.map(java.lang.Double.longBitsToDouble).filter(_.isFinite),
        Gen.double(-1e9, 1e9),
        Gen.int.map(_.toDouble),
        Gen.elements(0.0, -0.0, Double.MinPositiveValue, Double.MaxValue, 9007199254740993.0)
      )
      check(doubles): double =>
        val kept = NormalForm(Json.fromDoubleOrNull(double)).asNumber.map(_.toDouble)
        assertTrue(kept.contains(double), kept.forall(kept => kept != 0 || 1 / kept > 0))
    ,
    test("the shortest form leaves out the zeros that end a number's decimals, so JSON that is equal has one text"):
      val numbers = List(
        "1.50" -> "1.5",
        "-0.50" -> "-0.5",
        "10.0" -> "10",
        "100" -> "100",
        "1E+2" -> "100",
        "0.00" -> "0",
        "-0.0" -> "0",
        "0.050" -> "0.05"
      )
      def labels(weight: String) =
        Json.arr(Json.obj("weight" -> StorableTest.number(weight), "name" -> Json.fromString("1.50")), Json.Null)
      assertTrue(
        numbers.map((written, _) => NormalForm.shortest(StorableTest.number(written)).noSpaces) == numbers.map(_._2),
        NormalForm.shortest(labels("1.50")).noSpaces == """[{"name":"1.50","weight":1.5},null]""",
        NormalForm.shortest(labels("1.500")).noSpaces == NormalForm.shortest(labels("15e-1")).noSpaces
      )
    ,
    test("a number that no store holds stays as it is, however many digits it has"):
      val beyond = List("1e131072", "0e-16384", "1e2147483647", "-1e-2147483647", "1e99999999999999999999")
      assertTrue(beyond.map(text => NormalForm(StorableTest.number(text)).noSpaces) == beyond)
  )
