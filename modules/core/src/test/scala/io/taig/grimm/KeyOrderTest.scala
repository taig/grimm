package io.taig.grimm

import io.circe.Json
import zio.test.*

import java.nio.charset.StandardCharsets

/** The order every store keeps an object's keys in. */
object KeyOrderTest extends ZIOSpecDefault:
  /** The bytes of `text` in UTF-8, each from 0 to 255. */
  def bytes(text: String): List[Int] = text.getBytes(StandardCharsets.UTF_8).toList.map(_ & 0xff)

  /** The keys of every object in `json`, the outer ones first. */
  def keys(json: Json): List[List[String]] = json.arrayOrObject(
    Nil,
    _.toList.flatMap(keys),
    fields => fields.keys.toList :: fields.values.toList.flatMap(keys)
  )

  override def spec: Spec[TestEnvironment, Any] = suite("KeyOrderTest")(
    test("shorter keys come first, counted in the bytes of UTF-8, and those of one length by their bytes"):
      val texts = Gen
        .listOfBounded(0, 3)(Gen.elements("a", "Z", "\u0001", "ä", "\uffff", "\ud83d\ude00"))
        .map(_.mkString)
      check(Gen.listOf(texts)): texts =>
        val ordered = keys(KeyOrder(Json.fromFields(texts.map(_ -> Json.Null)))).flatten
        val order = Ordering.by[List[Int], Int](_.size).orElse(Ordering.Implicits.seqOrdering[List, Int]).on(bytes)
        assertTrue(ordered == texts.distinct.sorted(using order))
    ,
    test("every object is ordered, however deep it is, and nothing else changes"):
      val inner = Json.obj("bb" -> Json.fromInt(1), "a" -> Json.fromString("text"))
      val json = Json.obj("list" -> Json.arr(inner, Json.fromInt(3), Json.fromInt(2)), "one" -> inner)
      val ordered = KeyOrder(json)
      assertTrue(
        keys(ordered) == List(List("one", "list"), List("a", "bb"), List("a", "bb")),
        // Two objects are equal whatever the order of their keys
        ordered == json,
        KeyOrder(ordered).noSpaces == ordered.noSpaces
      )
  )
