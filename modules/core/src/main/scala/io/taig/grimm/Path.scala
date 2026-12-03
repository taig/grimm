package io.taig.grimm

import scala.annotation.targetName

/** A field path from an `R` down to an `A`, written as plain field selection: `event => event.location.shelf`.
  *
  * Selecting a field is the only thing a path can do. Its members are exactly the fields of `A`, each again a path, so
  * anything but field access fails to compile and a tag or binding can never disagree with the data it reads. The names
  * it selected are kept, because a path is a declared edge that the event model exports, not an opaque function.
  *
  * A path to an `Option[A]` selects through it with `present`: `session => session.slot.present.start` is a path to an
  * `Option[Instant]` if `slot` is optional, absent wherever `slot` is.
  */
final class Path[R, A] private (private[grimm] val names: List[String], private[grimm] val read: R => A)
    extends Selectable:
  type Fields = NamedTuple.Map[NamedTuple.From[A], [x] =>> Path[R, x]]

  def selectDynamic(name: String): Path[R, Any] = new Path(names :+ name, root => Path.field(read(root), name))

object Path:
  /** The path that selects nothing, which every declared path starts from. */
  private[grimm] def root[A]: Path[A, A] = new Path(Nil, identity)

  /** The path that selected `names`, reading them with `read`. */
  private[grimm] def apply[R, A](names: List[String], read: R => A): Path[R, A] = new Path(names, read)

  extension [R, A](path: Path[R, Option[A]])
    /** The value the `Option` holds, whose fields are optional in turn. Not a member selection, so a field named
      * `present` is still selected as one.
      */
    def present: Path.Through[R, A] = Through(path)

  extension [R, Id, A](path: Path[R, Personal[Id, A]])
    /** The value of the personal value at `path` if it is revealed, and absent once it is shredded, so a lookup never
      * finds a shredded value by what it was. Not a member selection, so a field named `revealed` is still selected as
      * one.
      */
    def revealed: Path[R, Option[A]] = Path(path.names, root => path.read(root).revealed)

  extension [R, Id, A](path: Path[R, Option[Personal[Id, A]]])
    /** The value of the personal value at `path` if there is one and it is revealed, and absent otherwise. */
    @targetName("revealedThrough")
    def revealed: Path[R, Option[A]] = Path(path.names, root => path.read(root).flatMap(_.revealed))

  /** A path to an `Option[A]`, whose members are the fields of `A`, each optional: absent wherever the `Option` is. A
    * field that is optional itself is optional twice, so that a path never reads less than its type says.
    */
  final class Through[R, A] private[Path] (path: Path[R, Option[A]]) extends Selectable:
    type Fields = NamedTuple.Map[NamedTuple.From[A], [x] =>> Path[R, Option[x]]]

    def selectDynamic(name: String): Path[R, Option[Any]] =
      new Path(path.names :+ name, root => path.read(root).map(field(_, name)))

  /** A field of a case class, or of a value that names its members the same way, such as [[Parameters]]. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def field(value: Any, name: String): Any =
    // Only ever called with a field selected through `Fields`, which exists for products alone
    val product = value.asInstanceOf[Product]
    product.productElement(product.productElementNames.indexOf(name))
