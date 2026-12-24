package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.codec.JsonTextEncoder

import scala.annotation.publicInBinary
import scala.compiletime.constValue
import scala.compiletime.error
import scala.compiletime.ops.string.Matches

/** A tag as it is stored and matched: its tag type's name and, unless the tag type is bare, the printed value. Shown as
  * `Shelf:7` or `Rare`. Matching is exact equality.
  */
final case class Tag(tagType: String, value: Option[String]):
  def show: String = value.fold(tagType)(value => s"$tagType:$value")

object Tag:
  /** The tag of a valued tag type. */
  def apply(tagType: String, value: String): Tag = Tag(tagType, Some(value))

  /** The tag that `show` printed as `shown`: split at its first colon, so a value may contain colons, and bare when it
    * has none. A tag type's name never contains one.
    */
  def parse(shown: String): Tag = shown.indexOf(':') match
    case -1    => Tag(shown, None)
    case colon => Tag(shown.take(colon), Some(shown.drop(colon + 1)))

/** A valued tag type: a permanent literal name `N`, and the text schema its values of type `V` are printed with. A
  * [[Subject]] is one whose values are data subjects.
  */
sealed class TagType[N <: String, V] @publicInBinary private[grimm] (
    val name: N,
    val schema: Json.Primitive.Text[V],
    val description: Option[String]
):
  def apply(value: V): Tag = Tag(name, JsonTextEncoder.encode(schema, value))

  /** The tag of `value`, which a declaration typed as a value of this tag type. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private[grimm] def untyped(value: Any): Tag = apply(value.asInstanceOf[V])

  /** Tags an event with the value at `path`, exactly one per event. */
  def of[R](path: Path[R, V]): TagSelector[R, N] =
    TagSelector(name, path.names, TagSelector.Cardinality.One, Some(schema), root => List(apply(path.read(root))))

  /** Tags an event with the value at `path` if there is one. */
  def optional[R](path: Path[R, Option[V]]): TagSelector[R, N] =
    TagSelector(
      name,
      path.names,
      TagSelector.Cardinality.Optional,
      Some(schema),
      root => path.read(root).map(apply).toList
    )

  /** Tags an event with every value of the collection at `path`. */
  def each[R, C](path: Path[R, C])(using values: C <:< Iterable[V]): TagSelector[R, N] =
    TagSelector(
      name,
      path.names,
      TagSelector.Cardinality.Each,
      Some(schema),
      root => values(path.read(root)).map(apply).toList
    )

  /** This tag type as a decision model's parameter that takes at most one value: `(voucher = Voucher.optional)`. */
  def optional: TagType.Optional[N, V] = TagType.Optional(this)

  /** This tag type as a decision model's parameter that takes a set of values: `(donors = User.each)`. */
  def each: TagType.Each[N, V] = TagType.Each(this)

  def description(text: String): TagType[N, V] = TagType(name, schema, Some(text))

  private[grimm] def reference: TagType.Reference = TagType.Reference(name, Some(schema))

object TagType:
  /** A tag type as an element of an event model refers to it: its name, and the schema its values are printed and read
    * through, which a bare one has none of.
    *
    * Two that are equal are the same tag type, however often it is declared, and whether or not each is described or a
    * subject, since only the name and the schema say what a tag is written as and read as. Schemas are equal if they
    * are made of the same parts, and a function in one only equals itself (ADR 0041).
    */
  final private[grimm] case class Reference(name: String, schema: Option[Json.Primitive.Text.Reader[?]])

  /** A parameter of the tag type `tagType` that takes at most one value. */
  final class Optional[N <: String, V] private[grimm] (val tagType: TagType[N, V])

  /** A parameter of the tag type `tagType` that takes a set of values. */
  final class Each[N <: String, V] private[grimm] (val tagType: TagType[N, V])

/** A valued tag type whose values are data subjects, each with a key of its own: a person whose personal values the
  * domain records, wrapped in [[personal]] so they are stored encrypted under that key and erased with it.
  */
final class Subject[N <: String, V] @publicInBinary private[grimm] (
    name: N,
    schema: Json.Primitive.Text[V],
    description: Option[String]
) extends TagType[N, V](name, schema, description):
  override def description(text: String): Subject[N, V] = Subject(name, schema, Some(text))

/** A bare tag type: a permanent literal name `N` and no values. Its one tag is carried by the events it concerns. */
final class BareTagType[N <: String] @publicInBinary private[grimm] (val name: N, val description: Option[String]):
  /** The tag of this tag type. */
  val tag: Tag = Tag(name, None)

  /** Tags every event of the event type. */
  def always: TagSelector[Any, N] = TagSelector(name, Nil, TagSelector.Cardinality.Always, None, _ => List(tag))

  /** Tags the events whose field at `path` is true. */
  def when[R](path: Path[R, Boolean]): TagSelector[R, N] =
    TagSelector(
      name,
      path.names,
      TagSelector.Cardinality.When,
      None,
      root => if path.read(root) then List(tag) else Nil
    )

  def description(text: String): BareTagType[N] = BareTagType(name, Some(text))

  private[grimm] def reference: TagType.Reference = TagType.Reference(name, schema = None)

object BareTagType:
  /** The name of a bare tag type. */
  type Name[X] <: String = X match
    case BareTagType[n] => n

/** How an `R` derives the tags of the tag type `N`: through a declared field path, with a cardinality, their values
  * printed through `schema`, which a bare tag type has none of.
  */
final class TagSelector[-R, N <: String] private[grimm] (
    val tagType: N,
    val path: List[String],
    val cardinality: TagSelector.Cardinality,
    private[grimm] val schema: Option[Json.Primitive.Text.Reader[?]],
    private[grimm] val derive: R => List[Tag]
):
  private[grimm] def reference: TagType.Reference = TagType.Reference(tagType, schema)

object TagSelector:
  /** How many tags a selector derives from the field at its path. */
  enum Cardinality:
    /** Exactly one, the field's value. */
    case One

    /** At most one, the value of an optional field. */
    case Optional

    /** One per value of a collection field. */
    case Each

    /** The bare tag, on every event. The selector has no path. */
    case Always

    /** The bare tag, on the events whose boolean field is true. */
    case When

  /** The names of the tag types a single selector or a tuple of selectors declares, as a union. */
  type Names[X] = Tuple.Union[Tuple.Map[Several.Tupled[X], Name]]

  type Name[X] = X match
    case TagSelector[?, n] => n

/** Fails to compile if the literal name `N` contains a colon, which separates a stored tag's type from its value. */
private[grimm] inline def colonless[N <: String]: Unit =
  inline if constValue[Matches[N, ".*:.*"]] then error("A tag type's name can't contain a colon: " + constValue[N])
