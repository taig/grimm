package io.taig.grimm

import zio.test.*

/** What a cursor prints and reads back. */
object CursorTest extends ZIOSpecDefault:
  override def spec: Spec[TestEnvironment, Any] = suite("CursorTest")(
    test("a cursor at a point reads back as it was printed"):
      val cursor = Cursor(Some(Cursor.Value.Point(Point(52.390569, -0.1))), List("a"))
      assertTrue(Cursor.parse(cursor.print) == Some(cursor))
    ,
    test("a cursor at a point that isn't finite doesn't read, since no row is there"):
      val points = List(Point(Double.NaN, 0), Point(0, Double.PositiveInfinity), Point(Double.NegativeInfinity, 0))
      assertTrue(points.forall(point => Cursor.parse(Cursor(Some(Cursor.Value.Point(point)), List("a")).print).isEmpty))
  )
