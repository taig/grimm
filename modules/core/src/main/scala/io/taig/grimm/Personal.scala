package io.taig.grimm

import io.circe.Json as CirceJson
import io.taig.otter.Convert
import io.taig.otter.Json
import io.taig.otter.JsonSchemaKeys
import io.taig.otter.JsonSchemaProfile
import io.taig.otter.codec.JsonSchemaRenderer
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

  /** What a schema says about personal values, from the JSON Schema it renders: the subjects of the personal values it
    * holds, the subjects of those it holds inside another one, and whether a field of its own is named [[Field]].
    */
  final private[grimm] case class Survey(subjects: Set[String], nested: Set[String], reserved: Boolean):
    def ++(other: Survey): Survey =
      Survey(subjects ++ other.subjects, nested ++ other.nested, reserved || other.reserved)

  private[grimm] object Survey:
    val empty: Survey = Survey(Set.empty, Set.empty, reserved = false)

    /** The survey of what `schema` writes. */
    def writer(schema: Json.Writer[?]): Survey =
      apply(JsonSchemaRenderer.writer(JsonSchemaProfile.Draft202012).render(schema).value)

    /** The survey of what `schema` reads. */
    def reader(schema: Json.Reader[?]): Survey =
      apply(JsonSchemaRenderer.reader(JsonSchemaProfile.Draft202012).render(schema).value)

    /** Walks `document` from its root, following each reference into `$defs` once per path, so a recursive schema ends.
      * A value is never a schema, so `const`, `default`, `enum` and `examples` are left out.
      */
    private def apply(document: CirceJson): Survey =
      val definitions = document.hcursor.downField("$defs").focus.flatMap(_.asObject)
      val values = Set("$defs", "const", "default", "enum", "examples")

      def walk(json: CirceJson, inside: Option[String], followed: Set[String]): Survey =
        json.arrayOrObject(
          empty,
          _.map(walk(_, inside, followed)).foldLeft(empty)(_ ++ _),
          node =>
            val subject = node(Keyword).flatMap(_.asString)
            val own = subject match
              case Some(subject) => Survey(Set(subject), inside.map(_ => subject).toSet, reserved = false)
              case None          =>
                Survey(Set.empty, Set.empty, node("properties").flatMap(_.asObject).exists(_.contains(Field)))
            val referenced = node("$ref")
              .flatMap(_.asString)
              .map(_.stripPrefix("#/$defs/"))
              .filterNot(followed.contains)
              .flatMap(name => definitions.flatMap(_(name)).map(name -> _))
              .fold(empty)((name, definition) => walk(definition, inside, followed + name))
            node.toList
              .filterNot((key, _) => values.contains(key))
              .map((_, child) => walk(child, subject.orElse(inside), followed))
              .foldLeft(own ++ referenced)(_ ++ _)
        )

      walk(document, inside = None, followed = Set.empty)
