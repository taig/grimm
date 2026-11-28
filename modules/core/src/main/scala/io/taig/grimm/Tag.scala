package io.taig.grimm

import io.taig.otter.Json
import io.taig.otter.codec.JsonTextEncoder

/** A tag as it is stored and matched: its tag type's name and the printed value, `Shelf:7`. Matching is exact equality.
  */
final case class Tag(tagType: String, value: String):
  def show: String = s"$tagType:$value"

object Tag:
  /** The tag that `show` printed as `shown`: split at its first colon, so a value may contain colons. */
  def parse(shown: String): Tag =
    val (tagType, value) = shown.span(_ != ':')
    Tag(tagType, value.drop(1))

/** A valued tag type: a permanent literal name `N`, and the text schema its values of type `V` are printed with. */
final class TagType[N <: String, V] private[grimm] (
    val name: N,
    val schema: Json.Primitive.Text[V],
    val description: Option[String]
):
  def apply(value: V): Tag = Tag(name, JsonTextEncoder.encode(schema, value))

  /** Tags an event with the value at `path`, exactly one per event. */
  def of[R](path: Path[R, V]): TagSelector[R, N] = TagSelector(name, path.names, root => apply(path.read(root)))

  def description(text: String): TagType[N, V] = TagType(name, schema, Some(text))

/** How an `R` derives one tag of the tag type `N`: through a declared field path. */
final class TagSelector[R, N <: String] private[grimm] (
    val tagType: N,
    val path: List[String],
    private[grimm] val derive: R => Tag
)

object TagSelector:
  /** The names of the tag types a single selector or a tuple of selectors declares, as a union. */
  type Names[X] = Tuple.Union[Tuple.Map[Several.Tupled[X], Name]]

  type Name[X] = X match
    case TagSelector[?, n] => n
