package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.component.JsonComponent.*

/** A place on the Earth, by its `latitude` and `longitude` in degrees. [[Near]] finds rows by how far their points lie
  * from one, along the surface of a sphere of the Earth's mean radius.
  */
final case class Point(latitude: Double, longitude: Double)

object Point:
  /** `{"latitude": …, "longitude": …}`, each a number. */
  val schema: Json.Record[Point] = (field("latitude", double) :* field("longitude", double)).to[Point]
