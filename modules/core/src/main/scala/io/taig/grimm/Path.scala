package io.taig.grimm

/** A field path from an `R` down to an `A`, written as plain field selection: `e => e.location.shelf`.
  *
  * Selecting a field is the only thing a path can do. Its members are exactly the fields of `A`, each again a path, so
  * anything but field access fails to compile and a tag or binding can never disagree with the data it reads. The names
  * it selected are kept, because a path is a declared edge that the event model exports, not an opaque function.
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

  /** A field of a case class, or of a value that names its members the same way, such as [[Parameters]]. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def field(value: Any, name: String): Any =
    // Only ever called with a field selected through `Fields`, which exists for products alone
    val product = value.asInstanceOf[Product]
    product.productElement(product.productElementNames.indexOf(name))
