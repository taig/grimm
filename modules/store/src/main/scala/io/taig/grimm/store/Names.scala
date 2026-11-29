package io.taig.grimm.store

import java.nio.charset.StandardCharsets

/** The names a store gives what a read model derives: a column per kept-by tag type, `state`, `position`, a column per
  * path its lookups filter on, and an index per lookup. Every store refuses the same read models, so that a model that
  * runs in memory runs on Postgres too, whose identifiers are at most 63 bytes.
  */
private[grimm] object Names:
  /** The longest identifier Postgres keeps whole. */
  val limit: Int = 63

  /** A declared name, such as a read model's or a tag type's, as an identifier: `ShelfStock` is `shelf_stock`. */
  def snake(name: String): String =
    name.replaceAll("([a-z0-9])([A-Z])", "$1_$2").replaceAll("([A-Z]+)([A-Z][a-z])", "$1_$2").toLowerCase

  /** The column derived from the path `path` into a read model's state: `slot.start` is `slot_start`. */
  def column(path: List[String]): String = path.map(snake).mkString("_")

  /** The index of the lookup `lookup` of `readModel`'s version: `directory_v1_lookup_by_slug`. Its `lookup` part keeps
    * it apart from the indexes every version has.
    */
  def index(readModel: Backend.ReadModel, lookup: Backend.Lookup): String =
    s"${snake(readModel.id.name)}_v${readModel.id.version}_lookup_${snake(lookup.name)}"

  /** Why `readModel` can't be stored, if it can't: a name that two of its columns share, or one that is too long. */
  def refusal(readModel: Backend.ReadModel): Option[Defect.Unnameable] =
    val columns = readModel.keys.map(snake) ++ List("state", "position") ++ readModel.columns.map(column)
    val shared = columns.diff(columns.distinct)
    val long = (readModel.columns.map(column) ++ readModel.lookups.map(index(readModel, _)))
      .filter(_.getBytes(StandardCharsets.UTF_8).length > limit)
    (shared ++ long).headOption.map(Defect.Unnameable(readModel.id, _))
