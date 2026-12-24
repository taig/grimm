package io.taig.grimm.store

import io.circe.Json
import io.taig.grimm.Circle
import io.taig.grimm.Point

/** Distances on a sphere of the Earth's mean radius, as every store measures them for [[io.taig.grimm.Near]].
  *
  * A point is its unit vector, which the store computes once, here, and hands every backend. Two points are as far
  * apart as the [[chord]] between their vectors says: the square of the straight line through the sphere, which is four
  * times the haversine of the angle between them, so it grows with their distance along the surface. A chord is three
  * differences, three squares and two sums, which IEEE 754 rounds alike everywhere, so every backend that computes it
  * in that order finds the same distances to the last bit and the same ties. Trigonometry, which no two math libraries
  * round alike, only ever runs here.
  */
private[grimm] object Sphere:
  /** The Earth's mean radius in meters, as the IUGG gives it. */
  val radius: Double = 6371008.8

  /** A point as its unit vector. */
  final case class Vector(x: Double, y: Double, z: Double):
    /** `[x, y, z]`. */
    def json: Json = Json.arr(Json.fromDoubleOrNull(x), Json.fromDoubleOrNull(y), Json.fromDoubleOrNull(z))

  object Vector:
    /** The vector `json` writes as `[x, y, z]`, if it does. */
    def read(json: Json): Option[Vector] =
      json.asArray.map(_.toList.map(_.asNumber.map(_.toDouble))) match
        case Some(List(Some(x), Some(y), Some(z))) => Some(Vector(x, y, z))
        case _                                     => None

  /** The unit vector of `point`, each coordinate as [[coordinate]] keeps it. */
  def vector(point: Point): Vector =
    val latitude = math.toRadians(point.latitude)
    val longitude = math.toRadians(point.longitude)
    Vector(
      coordinate(math.cos(latitude) * math.cos(longitude)),
      coordinate(math.cos(latitude) * math.sin(longitude)),
      coordinate(math.sin(latitude))
    )

  /** `value`, or zero if it is closer to it than any two places on the Earth are apart. So two coordinates that differ
    * at all differ by enough for the square of the difference in a [[chord]] to be more than zero, where Postgres fails
    * a product that rounds to it. It also leaves no negative zeros, which a database may not keep.
    */
  private def coordinate(value: Double): Double = if math.abs(value) < 1e-100 then 0.0 else value

  /** The square of the chord between `point` and `center`,
    * `xDifference * xDifference + yDifference * yDifference + zDifference * zDifference` with
    * `xDifference = point.x - center.x`, summed from the left: every backend computes it in exactly this order.
    */
  def chord(point: Vector, center: Vector): Double =
    val xDifference = point.x - center.x
    val yDifference = point.y - center.y
    val zDifference = point.z - center.z
    xDifference * xDifference + yDifference * yDifference + zDifference * zDifference

  /** The greatest chord of a point within `meters` of a center: none for a negative radius, and more than any chord for
    * half the circumference or more.
    */
  def within(meters: Double): Double =
    val angle = meters / radius
    if meters < 0 then -1.0
    else if angle >= math.Pi then 5.0
    else
      val chord = 2 * math.sin(angle / 2)
      chord * chord

  /** `circle` as a backend receives it: `{"center": [x, y, z], "within": …, "margin": …}`, with the greatest chord of a
    * point within it, and a margin no coordinate of such a point differs from the center's by more than.
    */
  def json(circle: Circle): Json =
    val chord = within(circle.meters)
    // Wider than the chord itself, so no rounding ever leaves a point within outside the margin
    val margin = if chord < 0 then 0.0 else math.sqrt(chord) * (1 + 1e-9) + 1e-12
    Json.obj(
      "center" -> vector(circle.center).json,
      "within" -> Json.fromDoubleOrNull(chord),
      "margin" -> Json.fromDoubleOrNull(margin)
    )
