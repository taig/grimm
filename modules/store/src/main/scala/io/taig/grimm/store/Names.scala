package io.taig.grimm.store

import cats.syntax.all.*
import io.taig.grimm.ReadModel

import java.nio.charset.StandardCharsets

/** The names a store gives what a read model derives: a view, a table per version with a column per kept-by tag type,
  * `state`, `position` and a column per path its lookups use, the table's primary key, and an index per lookup and
  * index method. Every store refuses the same read models, so that a model that runs in memory runs on Postgres too,
  * whose identifiers are at most 63 bytes, and where every table, view and index of one schema shares one namespace.
  *
  * None of these names can be one of Grimm's own tables or indexes (ADR 0028): every view starts with `view_`, and
  * every other name starts with a version's table, `<name>_v<n>`, while no name of Grimm's own starts with `view_` or
  * holds `_v` and a digit.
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
    * `directory_v1_lookup_by_tag_gin`, if it tests membership or the beginnings of texts, and a GiST,
    * `directory_v1_lookup_near_gist`, if it tests nearness or overlap. Their `lookup` part keeps them apart from the
    * indexes every version has.
    */
  def indexes(readModel: Backend.ReadModel, lookup: Backend.Lookup): Indexes =
    val name = s"${snake(readModel.id.name)}_v${readModel.id.version}_lookup_${snake(lookup.name)}"
    def uses(method: Method) = lookup.parts.exists(part => Method(part.kind).contains(method))
    Indexes(
      Option.when(uses(Method.Btree))(name),
      Option.when(uses(Method.Gin))(s"${name}_gin"),
      Option.when(uses(Method.Gist))(s"${name}_gist")
    )

  /** The names of a lookup's indexes, by index method. */
  final case class Indexes(btree: Option[String], gin: Option[String], gist: Option[String]):
    /** Every name, the B-tree's first. */
    val toList: List[String] = btree.toList ++ gin.toList ++ gist.toList

  /** The index method that serves a part. */
  enum Method:
    /** A B-tree, which serves equality, ranges, orderings of scalars and what is due. */
    case Btree

    /** A GIN, which serves membership and the beginnings of texts. */
    case Gin

    /** A GiST, which serves nearness and overlap. */
    case Gist

  object Method:
    /** The index method that serves a part of the kind `kind`, or none if it is only tested on the rows that other
      * parts find, as what a row doesn't hold is (ADR 0061).
      */
    def apply(kind: io.taig.grimm.Lookup.Kind): Option[Method] = kind match
      case io.taig.grimm.Lookup.Kind.Contains | io.taig.grimm.Lookup.Kind.StartsWith => Some(Gin)
      case io.taig.grimm.Lookup.Kind.Near | io.taig.grimm.Lookup.Kind.Overlaps       => Some(Gist)
      case io.taig.grimm.Lookup.Kind.Equal | io.taig.grimm.Lookup.Kind.Range | io.taig.grimm.Lookup.Kind.Ascending |
          io.taig.grimm.Lookup.Kind.Descending | io.taig.grimm.Lookup.Kind.Due =>
        Some(Btree)
      case io.taig.grimm.Lookup.Kind.ContainsNone => None

  /** The view of `readModel`'s current version: `view_shelf_stock`. */
  def view(readModel: Backend.ReadModel): String = s"view_${snake(readModel.id.name)}"

  /** The table of `readModel`'s version: `shelf_stock_v1`. */
  def table(readModel: Backend.ReadModel): String = table(readModel.id.name, readModel.id.version)

  /** The table of the version `version` of the read model named `name`, declared or not. */
  def table(name: String, version: Int): String = s"${snake(name)}_v$version"

  /** The constraint of the primary key over `readModel`'s keys, and its index, if it has keys: `shelf_stock_v1_pkey`.
    */
  def primaryKey(readModel: Backend.ReadModel): Option[String] =
    Option.when(readModel.keys.nonEmpty)(s"${table(readModel)}_pkey")

  /** The index that keeps the single row of `readModel` unique, if it has no keys: `tally_v1_global`. */
  def global(readModel: Backend.ReadModel): Option[String] =
    Option.when(readModel.keys.isEmpty)(s"${table(readModel)}_global")

  /** The columns of `readModel`'s table: a column per kept-by tag type, `state`, `position` and a column per path its
    * lookups use.
    */
  def columns(readModel: Backend.ReadModel): List[String] =
    readModel.keys.map(snake) ++ List("state", "position") ++ readModel.columns.map(derived => column(derived.path))

  /** What `readModel` names in its schema, beside the store's own tables: its view, its version's table, the table's
    * primary key or unique index, and the indexes of its lookups.
    */
  def relations(readModel: Backend.ReadModel): List[String] =
    List(view(readModel), table(readModel)) ++ primaryKey(readModel) ++ global(readModel) ++
      readModel.lookups.flatMap(indexes(readModel, _).toList)

  /** Why `readModels` can't be stored together, if they can't: the first name, in their order, that is empty, is too
    * long, or is given twice. Each read model's columns come before its tables, views and indexes. Columns need only
    * differ within their table, and tables, views and indexes within the schema, across every read model.
    */
  def refusal(readModels: List[Backend.ReadModel]): Option[Defect.Unnameable] =
    import Defect.Unnameable.Reason
    val names = readModels.flatMap: readModel =>
      columns(readModel).map((readModel.id, Namespace.Table(readModel.id), _)) ++
        relations(readModel).map((readModel.id, Namespace.Schema, _))
    names.zipWithIndex.collectFirstSome:
      case ((readModel, namespace, name), index) =>
        val reason =
          if name.isEmpty then Some(Reason.Empty)
          else if long(name) then Some(Reason.TooLong)
          else names.take(index).collectFirst { case (owner, `namespace`, `name`) => Reason.Taken(owner) }
        reason.map(Defect.Unnameable(readModel, name, _))

  /** Where a name has to differ from every other: a column within its read model's table, anything else within the
    * schema.
    */
  private enum Namespace:
    /** The columns of the table of the read model `of`. */
    case Table(of: ReadModel.Id)

    /** The tables, views and indexes of the store's schema. */
    case Schema

  /** Whether `name` is longer than Postgres keeps whole. */
  def long(name: String): Boolean = name.getBytes(StandardCharsets.UTF_8).length > limit
