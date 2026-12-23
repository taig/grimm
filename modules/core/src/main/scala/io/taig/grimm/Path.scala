package io.taig.grimm

import scala.annotation.publicInBinary
import scala.annotation.targetName
import scala.compiletime.constValueTuple

/** A field path from an `R` down to an `A`, written as plain field selection: `event => event.location.shelf`.
  *
  * Selecting a field is the only thing a path can do. Its members are exactly the fields of `A`, each again a path, so
  * anything but field access fails to compile and a tag or binding can never disagree with the data it reads. The names
  * it selected are kept, because a path is a declared edge that the event model exports, not an opaque function.
  *
  * A path to an `Option[A]` selects through it with `present`: `session => session.slot.present.start` is a path to an
  * `Option[Instant]` if `slot` is optional, absent wherever `slot` is. A path to a `Map` or another collection selects
  * a field of everything in it with `each`: `state => state.sessions.each.conference` is a path to a set of them.
  */
final class Path[R, A] private (private[grimm] val names: List[String], private[grimm] val read: R => A)
    extends Path.To[R, A],
      Selectable:
  type Fields = NamedTuple.Map[NamedTuple.From[A], [x] =>> Path[R, x]]

  // Inline, because a named tuple has lost its names by the time a path reads it
  inline def selectDynamic(name: String): Path[R, Any] =
    Path.selecting(this, name, constValueTuple[NamedTuple.Names[NamedTuple.From[A]]])

object Path:
  /** What leads from an `R` to an `X`: a path, or what [[present]] and [[each]] go through before a field is selected.
    */
  sealed trait To[R, X]:
    private[grimm] def names: List[String]
    private[grimm] def read: R => X

  /** The path that selects nothing, which every declared path starts from. */
  private[grimm] def root[A]: Path[A, A] = new Path(Nil, identity)

  /** The path that selected `names`, reading them with `read`. */
  private[grimm] def apply[R, A](names: List[String], read: R => A): Path[R, A] = new Path(names, read)

  extension [R, X](path: Path[R, X])
    /** The value the `Option` holds, whose fields are optional in turn. An `Option` within the `Option` is one absence
      * more, so it goes through both. Not a member selection, so a field named `present` is still selected as one.
      */
    def present[A](using present: Present[X, A]): Path.Through[R, Option, A] =
      Through(path.names, [B] => (select: A => B) => (root: R) => present.value(path.read(root)).map(select))

    /** Everything the collection holds, the values of a `Map`, whose fields are each a set of what they are in all of
      * it. What is optional or a collection within it is gone through as well, so nothing absent is among it. Not a
      * member selection, so a field named `each` is still selected as one.
      */
    def each[A](using elements: Elements[X, A]): Path.Through[R, Set, A] =
      Through(path.names, [B] => (select: A => B) => (root: R) => elements.of(path.read(root)).map(select).toSet)

  extension [R, X](through: Path.Through[R, Option, X])
    /** Everything the collection holds, if there is one: [[each]] of an optional collection, which stays optional. */
    @targetName("eachThrough")
    def each[A](using elements: Elements[X, A]): Path.Through[R, [x] =>> Option[Set[x]], A] =
      Through(
        through.names,
        [B] => (select: A => B) => through.selecting(collection => elements.of(collection).map(select).toSet)
      )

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

  /** What a path goes through to the `A`s in an `F`, such as an `Option` or a set, whose members are the fields of `A`,
    * each in an `F`. A field that is optional or a set itself is one within the `F`, so that a path never reads less
    * than its type says.
    */
  final class Through[R, F[_], A] private[Path] (
      private[grimm] val names: List[String],
      private[grimm] val selecting: [B] => (A => B) => R => F[B]
  ) extends To[R, F[A]],
        Selectable:
    type Fields = NamedTuple.Map[NamedTuple.From[A], [x] =>> Path[R, F[x]]]

    override private[grimm] def read: R => F[A] = selecting(identity)

    inline def selectDynamic(name: String): Path[R, F[Any]] =
      Path.selectingThrough(this, name, constValueTuple[NamedTuple.Names[NamedTuple.From[A]]])

  /** Proof that an `X` is an `A` that may be absent, through any number of `Option`s. */
  sealed trait Present[X, A]:
    private[Path] def value(optional: X): Option[A]

  sealed trait Presence:
    given once: [A] => Present[Option[A], A]:
      override private[Path] def value(optional: Option[A]): Option[A] = optional

  object Present extends Presence:
    given within: [X, A] => (inner: Present[X, A]) => Present[Option[X], A]:
      override private[Path] def value(optional: Option[X]): Option[A] = optional.flatMap(inner.value)

  /** Proof that an `X` is a collection, whose elements, or whose values if it is a `Map`, hold the `A`s. An `Option`
    * isn't one: it is selected through with [[present]] first, so that nothing optional turns into nothing at all.
    */
  sealed trait Elements[X, A]:
    private[Path] def of(collection: X): Iterable[A]

  sealed trait Collections:
    given iterable: [X, Y, A] => (elements: X <:< Iterable[Y]) => (inner: Inside[Y, A]) => Elements[X, A]:
      override private[Path] def of(collection: X): Iterable[A] = elements(collection).flatMap(inner.of)

  object Elements extends Collections:
    given map: [X, K, Y, A] => (map: X <:< Map[K, Y]) => (inner: Inside[Y, A]) => Elements[X, A]:
      override private[Path] def of(collection: X): Iterable[A] = map(collection).values.flatMap(inner.of)

  /** What an element `X` of a collection holds: the `A`s in it if it is a collection or an `Option` itself, or else
    * itself.
    */
  sealed trait Inside[X, A]:
    private[Path] def of(element: X): Iterable[A]

  sealed trait Leaf:
    given itself: [A] => Inside[A, A]:
      override private[Path] def of(element: A): Iterable[A] = List(element)

  object Inside extends Leaf:
    given optional: [X, A] => (inner: Inside[X, A]) => Inside[Option[X], A]:
      override private[Path] def of(element: Option[X]): Iterable[A] = element.toList.flatMap(inner.of)

    given collection: [X, A] => (elements: Elements[X, A]) => Inside[X, A]:
      override private[Path] def of(element: X): Iterable[A] = elements.of(element)

  /** The path from the value at `path` to its field `name`, one of its `fields` in the order it declares them. */
  @publicInBinary private[grimm] def selecting[R, A](path: Path[R, A], name: String, fields: Tuple): Path[R, Any] =
    val select = field(name, fields)
    new Path(path.names :+ name, root => select(path.read(root)))

  /** The path from what `through` goes through to the field `name`, one of their `fields` in the order they are
    * declared.
    */
  @publicInBinary private[grimm] def selectingThrough[R, F[_], A](
      through: Through[R, F, A],
      name: String,
      fields: Tuple
  ): Path[R, F[Any]] = new Path(through.names :+ name, through.selecting(field(name, fields)))

  /** Reads the field `name` of a case class or a named tuple with `fields`, by its place among them. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def field(name: String, fields: Tuple): Any => Any =
    val index = fields.productIterator.indexOf(name)
    // Only ever called with a field selected through `Fields`, which exists for products alone
    value => value.asInstanceOf[Product].productElement(index)
