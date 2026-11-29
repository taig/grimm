package io.taig.grimm.store

import java.nio.charset.StandardCharsets

/** The names a store gives what a read model derives: a column per kept-by tag type, `state`, `position`, a column per
  * path its lookups use, and an index per lookup and index method. Every store refuses the same read models, so that a
  * model that runs in memory runs on Postgres too, whose identifiers are at most 63 bytes.
  */
private[grimm] object Names:
  /** The longest identifier Postgres keeps whole. */
  val limit: Int = 63

  /** A declared name, such as a read model's or a tag type's, as an identifier: `ShelfStock` is `shelf_stock`. */
  def snake(name: String): String =
    name.replaceAll("([a-z0-9])([A-Z])", "$1_$2").replaceAll("([A-Z]+)([A-Z][a-z])", "$1_$2").toLowerCase

  /** The column derived from the path `path` into a read model's state: `slot.start` is `slot_start`. */
  def column(path: List[String]): String = path.map(snake).mkString("_")

  /** The indexes of the lookup `lookup` of `readModel`'s version, one per index method it needs: a B-tree,
    * `directory_v1_lookup_by_slug`, if it tests equality or ranges or orders by a scalar, a GIN,
    * `directory_v1_lookup_by_tag_gin`, if it tests membership, and a GiST, `directory_v1_lookup_near_gist`, if it tests
    * nearness or overlap. Their `lookup` part keeps them apart from the indexes every version has.
    */
  def indexes(readModel: Backend.ReadModel, lookup: Backend.Lookup): Indexes =
    val name = s"${snake(readModel.id.name)}_v${readModel.id.version}_lookup_${snake(lookup.name)}"
    def uses(method: Method) = lookup.parts.exists(part => Method(part.kind) == method)
    Indexes(
      Option.when(uses(Method.Btree))(name),
      Option.when(uses(Method.Gin))(s"${name}_gin"),
      Option.when(uses(Method.Gist))(s"${name}_gist")
    )

  /** The names of a lookup's indexes, by index method. */
  final case class Indexes(btree: Option[String], gin: Option[String], gist: Option[String]):
    /** Every name, the B-tree's first. */
    def toList: List[String] = btree.toList ++ gin.toList ++ gist.toList

  /** The index method that serves a part. */
  enum Method:
    /** A B-tree, which serves equality, ranges and orderings of scalars. */
    case Btree

    /** A GIN, which serves membership. */
    case Gin

    /** A GiST, which serves nearness and overlap. */
    case Gist

  object Method:
    /** The index method that serves a part of the kind `kind`. */
    def apply(kind: io.taig.grimm.Lookup.Kind): Method = kind match
      case io.taig.grimm.Lookup.Kind.Contains                                  => Gin
      case io.taig.grimm.Lookup.Kind.Near | io.taig.grimm.Lookup.Kind.Overlaps => Gist
      case io.taig.grimm.Lookup.Kind.Equal | io.taig.grimm.Lookup.Kind.Range | io.taig.grimm.Lookup.Kind.Ascending |
          io.taig.grimm.Lookup.Kind.Descending =>
        Btree

  /** Why `readModel` can't be stored, if it can't: a name that two of its columns share, one that is too long, or the
    * empty name of a column of the whole state, which a lookup reads by its root path.
    */
  def refusal(readModel: Backend.ReadModel): Option[Defect.Unnameable] =
    val derived = readModel.columns.map(derivedColumn => column(derivedColumn.path))
    val columns = readModel.keys.map(snake) ++ List("state", "position") ++ derived
    val shared = columns.diff(columns.distinct)
    val long = (derived ++ readModel.lookups.flatMap(indexes(readModel, _).toList))
      .filter(_.getBytes(StandardCharsets.UTF_8).length > limit)
    (derived.filter(_.isEmpty) ++ shared ++ long).headOption.map(Defect.Unnameable(readModel.id, _))
