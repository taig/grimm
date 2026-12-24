package io.taig.grimm

import io.circe.Json as CirceJson
import io.taig.otter.Convert
import io.taig.otter.Json
import io.taig.otter.JsonSchemaKeys
import io.taig.otter.Metadata
import io.taig.otter.codec.JsonTextDecoder
import io.taig.otter.component.JsonComponent.*

/** A personal value: data in an event that belongs to the data subject `subject`, a value of a [[Subject]]. It reads
  * [[Personal.Revealed]] until that subject's erasure, and [[Personal.Shredded]] after, still naming the subject.
  *
  * Declared in a schema with [[personal]]. Its `toString` never shows the value, so no message prints it.
  */
enum Personal[+Id, +A]:
  /** The value, readable while its subject's key exists. */
  case Revealed(subject: Id, value: A)

  /** What remains once its subject's key is destroyed: only the subject. */
  case Shredded(subject: Id)

  /** The data subject the value belongs to. */
  def subject: Id

  /** The value changed by `function` if it is revealed, so a shredded one stays shredded: what an upcaster reshapes it
    * with.
    */
  def map[B](function: A => B): Personal[Id, B] = this match
    case Revealed(subject, value) => Revealed(subject, function(value))
    case Shredded(subject)        => Shredded(subject)

  /** The value if it is revealed. */
  def revealed: Option[A] = this match
    case Revealed(_, value) => Some(value)
    case Shredded(_)        => None

  override def toString: String = this match
    case Revealed(subject, _) => s"Revealed($subject, ***)"
    case Shredded(subject)    => s"Shredded($subject)"

object Personal:
  /** The field a personal value is written under, in every form: `{"$personal": {"subject": "User:42", "value": …}}`
    * once encoded, and without the value once shredded. No other field may have this name.
    */
  val Field: String = "$personal"

  /** `json` with every personal value of a subject that `erased` holds in its shredded plaintext form, its value
    * dropped: what reading it gives once the subject's key is destroyed. Other values, and the shredded ones, stay as
    * they are.
    */
  private[grimm] def shred(json: CirceJson, erased: Tag => Boolean): CirceJson = json.arrayOrObject(
    json,
    values => CirceJson.fromValues(values.map(shred(_, erased))),
    node =>
      node(Field).flatMap(_.asObject) match
        case Some(personal) =>
          val subject = personal("subject").flatMap(_.asString).map(Tag.parse)
          if subject.exists(erased) then CirceJson.obj(Field -> CirceJson.fromJsonObject(personal.remove("value")))
          else json
        case None => CirceJson.fromJsonObject(node.mapValues(shred(_, erased)))
  )

  /** The keyword a personal value's JSON Schema is marked with, naming its subject's tag type. */
  private[grimm] val Keyword: String = "x-grimm-subject"

  /** What a personal value's schema holds its subject under, which a [[Survey]] finds it by. */
  private val Key: Metadata.Key[Subject[?, ?]] = Metadata.Key("grimm-subject")

  /** The schema of a value of `subject` written through `schema`. The subject is written as its tag, which reads back
    * without a key, and the value only if it is revealed.
    */
  private[grimm] def schema[N <: String, Id, A](
      subject: Subject[N, Id],
      schema: Json[A]
  ): Json.Record.Of[Json.Node, Personal[Id, A]] =
    val tag: Json.Primitive.Text[Id] = codec(
      s"${subject.name}Subject",
      shown =>
        Tag.parse(shown) match
          case Tag(subject.name, Some(value)) =>
            JsonTextDecoder.decode(subject.schema, value).toEither.left.map(_.toString)
          case _ => Left(s"$shown isn't a tag of ${subject.name}"),
      subject(_).show
    )
    given Convert[(Id, Option[A]), Personal[Id, A]]:
      override def to(fields: (Id, Option[A])): Personal[Id, A] = fields match
        case (subject, Some(value)) => Revealed(subject, value)
        case (subject, None)        => Shredded(subject)
      override def from(personal: Personal[Id, A]): (Id, Option[A]) = (personal.subject, personal.revealed)
    field(
      Field,
      field("subject", tag) :* field("value", schema).optional(io.taig.otter.Field.Presence.Omitted)
    ).toRecord
      .to[Personal[Id, A]]
      .attr(JsonSchemaKeys.keywords, CirceJson.obj(Keyword -> CirceJson.fromString(subject.name)))
      .attr(Key, subject)

  /** What a schema says about personal values: the `subjects` of those it holds, the subjects of those it holds inside
    * another one, which are `nested`, and whether a field of its own is named [[Field]], which is `reserved`.
    */
  final private[grimm] case class Survey(
      subjects: List[Subject[?, ?]],
      nested: List[Subject[?, ?]],
      reserved: Boolean
  ):
    def ++(other: Survey): Survey =
      Survey(subjects ++ other.subjects, nested ++ other.nested, reserved || other.reserved)

  private[grimm] object Survey:
    val empty: Survey = Survey(subjects = Nil, nested = Nil, reserved = false)

    /** Walks `schema` from its root, going into each node once per path, so a recursive schema ends. */
    def apply(schema: Json.Node[?, ?]): Survey =
      def walk(node: Json.Node[?, ?], inside: Boolean, above: List[Json.Node[?, ?]]): Survey =
        if above.exists(_ eq node) then empty
        else
          val subject = Json.metadata(node).get(Metadata.Namespace.Global, Key)
          val own = Survey(
            subjects = subject.toList,
            nested = subject.filter(_ => inside).toList,
            reserved = subject.isEmpty && fields(node).exists(_.name == Field)
          )
          children(node).map(walk(_, inside || subject.isDefined, node :: above)).foldLeft(own)(_ ++ _)

      walk(schema, inside = false, above = Nil)

    /** The fields of `node`, if it is a record. */
    private def fields(node: Json.Node[?, ?]): List[io.taig.otter.Field[Json.Node, ?, ?]] = node match
      case Json.Record.Schema(record) => record.self.fields.toList.map(_.value.self.self)
      case _                          => Nil

    /** The schemas `node` is made of. */
    private def children(node: Json.Node[?, ?]): List[Json.Node[?, ?]] = node match
      case Json.Coerce.Schema(coerce)           => List(coerce.self.schema.value)
      case Json.Collection.Schema(collection)   => List(collection.self.schema.value)
      case Json.Constant.Schema(constant)       => List(constant.self.schema.value)
      case Json.Dictionary.Schema(dictionary)   => List(dictionary.self.key.value, dictionary.self.schema.value)
      case Json.Enumeration.Schema(enumeration) => List(enumeration.self.schema.value)
      case Json.Optional.Schema(optional)       => List(optional.self.schema.value)
      case Json.Record.Schema(_)                => fields(node).map(_.schema.value)
      case Json.Tuple.Schema(tuple)             => tuple.self.schemas.toList.map(_.value)
      case Json.Union.Schema(union) => union.self.branches.toNonEmptyList.toList.map(_.value.self.self.schema.value)
      case Json.Dynamic.Schema(_) | Json.Primitive.Boolean.Schema(_) | Json.Primitive.Number.Schema(_) |
          Json.Primitive.Text.Schema(_) =>
        Nil
