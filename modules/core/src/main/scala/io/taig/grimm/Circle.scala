package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

/** The argument of a [[Near]] filter: every point at most `meters` from `center`, along the surface of the Earth. A
  * negative radius holds no point, and one of half the Earth's circumference or more holds every point.
  */
final case class Circle(center: Point, meters: Double)

object Circle:
  /** `{"center": {"latitude": …, "longitude": …}, "meters": …}`. */
  val schema: Json.Record[Circle] = (field("center", Point.schema) :* field("meters", double)).to[Circle]
