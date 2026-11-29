package io.taig.grimm

import io.taig.otter.Json

import scala.annotation.targetName

/** A named read of the read model named `N`, declared with it: filters over its state `S` that must all hold, taking
  * the arguments `A`, answered by `Q` of rows: [[Option]] for a `single` lookup, [[List]] for a `list`, in the order of
  * the rows' keys. A row is its key `K` and its state.
  *
  * A store exposes it as a function, `store.lookup(Directory.bySlug)(slug)`, whose arguments are one value per filter,
  * in the order they are declared: the value itself for one filter, a tuple of them for several.
  */
final class Lookup[N <: String, K, S, A, Q[_]] private[grimm] (
    val name: String,
    val readModel: ReadModel[N, S, K, ?, ?, ?],
    val filters: List[Lookup.Filter[S, ?]],
    val answer: Lookup.Answer[Q]
):
  /** The arguments, one per filter in the order the filters are declared, each written by `write` through its filter's
    * schema.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[grimm] def arguments[J](arguments: A)(write: [X] => (Json[X], X) => J): List[J] =
    // `A` is the one filter's argument, or the tuple of every filter's argument
    val spread = filters match
      case List(_) => List(arguments)
      case _       => arguments.asInstanceOf[Product].productIterator.toList
    filters.zip(spread).map((filter, argument) => Lookup.written(filter, argument, write))

object Lookup:
  // Each argument has the type of the filter it is spread to
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def written[X, J](filter: Filter[?, X], argument: Any, write: [Y] => (Json[Y], Y) => J): J =
    write(filter.schema, argument.asInstanceOf[X])

  /** A row a lookup answers with: its key and its state. */
  type Row[K, S] = (key: K, state: S)

  /** The arguments of a lookup of the filters `P`: the one filter's argument, or a tuple of every filter's. */
  type Arguments[P] = P match
    case h *: t       => Tuple.Map[h *: t, Argument]
    case Filter[?, a] => a

  /** The argument of the filter `F`. */
  type Argument[F] = F match
    case Filter[?, a] => a

  /** A filter of a lookup over the state `S`, taking an argument of type `A`, made of one lookup kind. Its `path` into
    * the state is a derived column, named after the path, which the store writes with every row: the value `read` finds
    * there, written through `schema`, or none, which no argument matches.
    */
  sealed trait Filter[S, A]:
    def kind: Kind
    def path: List[String]
    def schema: Json[A]
    private[grimm] def read: S => Option[A]

  /** A lookup kind, from the closed set Grimm ships with the same behaviour in every store. */
  enum Kind:
    /** A row matches if its value at the path equals the argument. */
    case Equal

  /** How a lookup answers: with at most one row, or with every row that matches. */
  enum Answer[Q[_]]:
    /** At most one row. Two rows that match are a defect: what the declaration says is unique isn't. */
    case Single extends Answer[Option]

    /** Every row that matches, in the order of their keys. */
    case Every extends Answer[List]

    /** The rows of an answer, in order. */
    def toList[X](answer: Q[X]): List[X] = this match
      case Single => answer.toList
      case Every  => answer

    /** The answer of `rows`, which are at most one for a `Single` answer. */
    def of[X](rows: List[X]): Q[X] = this match
      case Single => rows.headOption
      case Every  => rows

/** The equality filter: a row matches if the value at `path` in its state equals the argument, written through
  * `schema`. A value inside an absent `Option` matches no argument.
  */
final class Equal[S, A] private (
    val path: List[String],
    val schema: Json[A],
    private[grimm] val read: S => Option[A]
) extends Lookup.Filter[S, A]:
  override def kind: Lookup.Kind = Lookup.Kind.Equal

object Equal:
  /** Rows whose value at `path` equals the argument, written through `schema`. */
  def apply[S, A](path: Path[S, A], schema: Json[A]): Equal[S, A] =
    new Equal(path.names, schema, state => Some(path.read(state)))

  /** Rows whose value at `path`, which may be absent, is present and equals the argument, written through `schema`. */
  @targetName("optional")
  def apply[S, A](path: Path[S, Option[A]], schema: Json[A]): Equal[S, A] = new Equal(path.names, schema, path.read)
