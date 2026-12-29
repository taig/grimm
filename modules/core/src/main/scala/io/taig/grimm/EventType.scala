package io.taig.grimm

import io.taig.otter.Json

import scala.annotation.implicitNotFound
import scala.annotation.publicInBinary
import scala.annotation.targetName
import scala.annotation.unused
import scala.compiletime.constValue
import scala.compiletime.error
import scala.compiletime.ops.any.ToString

/** An event type: a permanent literal name `N`, the current version's round-tripping schema for its data `A`, the
  * readers and upcasters of every older version, the tags derived from the data, whose tag type names are the union
  * `T`, and the subjects it erases, if its events are erasure events.
  *
  * Events are always written in the current version. One stored in an older version stays as it was written and is read
  * by its version's reader, then upcast one version at a time to the current one, so nothing past decoding ever sees an
  * older shape. An event type whose older versions don't reach down to 1 is an [[EventType.Evolving]], which nothing
  * accepts.
  */
final class EventType[N <: String, A, T] private[grimm] (
    val name: N,
    val version: Int,
    val schema: Json[A],
    private[grimm] val upcasts: List[EventType.Upcast],
    private[grimm] val selectors: List[TagSelector[A, ?]],
    val description: Option[String],
    private[grimm] val erased: List[Subject[?, ?]]
):
  /** The names of the subjects this event type erases, if its events are erasure events. */
  val erasing: List[String] = erased.map(_.name: String).distinct

  /** Declares the tags every event of this type carries, each derived from its data by a field path:
    * `.tags(event => (Session.of(event.session), Voucher.optional(event.voucher), Administrator.always))`. They are
    * derived from the current version, so they are the same for every version.
    */
  def tags[X](selectors: Path[A, A] => X)(using
      several: Several[X, TagSelector[A, ?]]
  ): EventType[N, A, TagSelector.Names[X]] =
    EventType(name, version, schema, upcasts, several.toList(selectors(Path.root)), description, erased)

  def description(text: String): EventType[N, A, T] =
    EventType(name, version, schema, upcasts, selectors, Some(text), erased)

  /** Declares every event of this type an erasure event of `subject`: once one is appended, the erasure runner destroys
    * the key of each of the subject's values among its tags, so their personal values read shredded from then on, and
    * rebuilds every read model row that held them. Compiles only if this event type carries `subject` as a tag.
    */
  def erases[S <: String](subject: Subject[S, ?])(using @unused carried: EventType.Carries[T, S]): EventType[N, A, T] =
    EventType(name, version, schema, upcasts, selectors, description, erased :+ subject)

  /** The tags of an event holding `data`, in declaration order, each once. */
  def tagsOf(data: A): List[Tag] = selectors.flatMap(_.derive(data)).distinct

  /** An event of this type, as `decide` emits it. */
  def apply(data: A): Emitted[N] = Emitted(this, data)

  /** The current version's data of an event whose data is stored at `version`: decoded by that version's reader through
    * `decode`, then upcast one version at a time, each upcaster reading the envelope the event is `recorded` with.
    */
  def read(version: Int, recorded: Recorded[Any])(
      decode: [S] => Json.Reader[S] => Either[String, S]
  ): Either[String, A] =
    reading(version).flatMap(reading => decode(reading.reader).map(reading.upcast(_, recorded)))

  /** How data stored at `version` is read: by that version's reader, then upcast to the current version. Refused for a
    * version this event type doesn't have.
    */
  private[grimm] def reading(version: Int): Either[String, EventType.Reading[A]] =
    if version == this.version then Right(EventType.Reading[A, A](schema, (data, _) => data))
    else
      upcasts.find(_.version == version) match
        case Some(oldest) =>
          // Upcasts are declared newest first, so the ones from `version` on, oldest first, lead to the current version
          val chain = upcasts.filter(_.version >= version).reverse
          Right(EventType.Reading[Any, A](oldest.reader, (data, recorded) => EventType.upcast(chain, data, recorded)))
        case None =>
          val known = if this.version == 1 then "1" else s"1 to ${this.version}"
          Left(s"$name has no version $version, only $known")

object EventType:
  type Name[X] <: String = X match
    case EventType[n, ?, ?] => n

  /** The names of the tag types an event type declares, as a union. */
  type Tags[X] = X match
    case EventType[?, ?, t] => t

  /** The names of a single event type or a tuple of them, as a union. */
  type Names[X] <: String = X match
    case EventType[n, ?, ?]      => n
    case EmptyTuple              => Nothing
    case EventType[n, ?, ?] *: t => n | Names[t]

  /** What declaring the version `V` of an event type gives: the event type itself once `V` is 1, otherwise an
    * [[Evolving]] declaration that still needs the upcaster from version `V - 1`, whose data is `B`.
    */
  type Upcasting[N <: String, A, T, V <: Int, B] = V match
    case 1 => EventType[N, A, T]
    case _ => Evolving[N, A, T, V, B]

  /** An event type at version `V` and above, whose data is `B` at version `V`: declared, but not usable until older
    * versions down to 1 are declared too, newest first:
    * `.upcastFrom(2, readerV2)(version2 => …).upcastFrom(1, readerV1)(…)`.
    */
  final class Evolving[N <: String, A, T, V <: Int, B] private[grimm] (
      val name: N,
      val version: Int,
      val schema: Json[A],
      private[grimm] val upcasts: List[Upcast],
      private[grimm] val selectors: List[TagSelector[A, ?]],
      val description: Option[String]
  ):
    /** Declares the tags every event of this type carries. See [[EventType#tags]]. */
    def tags[X](selectors: Path[A, A] => X)(using
        several: Several[X, TagSelector[A, ?]]
    ): Evolving[N, A, TagSelector.Names[X], V, B] =
      Evolving(name, version, schema, upcasts, several.toList(selectors(Path.root)), description)

    def description(text: String): Evolving[N, A, T, V, B] =
      Evolving(name, version, schema, upcasts, selectors, Some(text))

    /** Declares version `olderVersion`, the one before the oldest declared so far, read by `reader`. Its upcaster to
      * the next version follows: `.upcastFrom(1, readerV1)(version1 => …)`, or `((version1, recorded) => …)` to read
      * the envelope with the bounded context's metadata `M`.
      */
    def upcastFrom[K <: Int & Singleton, P, M](olderVersion: K, reader: Json.Reader[P])(using
        @unused precedes: Precedes[K, V],
        metadata: Metadata[M]
    ): Upcaster[N, A, T, K, P, B, M] = Upcaster(this, olderVersion, reader, metadata)

  /** The version `K` of an event type being declared, whose data `P` its upcaster turns into the next version's `B`. */
  final class Upcaster[N <: String, A, T, K <: Int, P, B, M] private[EventType] (
      evolving: Evolving[N, A, T, ?, B],
      olderVersion: K,
      reader: Json.Reader[P],
      metadata: Metadata[M]
  ):
    /** Upcasts with the pure, total `upcaster`. */
    def apply(upcaster: P => B): Upcasting[N, A, T, K, P] = declare((data, _) => upcaster(data), reads = None)

    /** Upcasts with the pure, total `upcaster`, which also reads the event's id, time recorded and metadata. */
    @targetName("applyRecorded")
    def apply(upcaster: (P, Recorded[M]) => B): Upcasting[N, A, T, K, P] = declare(upcaster, reads = Some(metadata))

    @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
    private def declare(upcaster: (P, Recorded[M]) => B, reads: Option[Metadata[?]]): Upcasting[N, A, T, K, P] =
      import evolving.*
      // A reading only ever hands this upcaster what `reader` decoded, and the envelope with the metadata decoded
      // through the event set's schema, which `EventModel#validate` holds to be the `Metadata[M]` it reads
      val all = upcasts :+ Upcast(olderVersion, reader, upcaster.asInstanceOf[(Any, Recorded[Any]) => Any], reads)
      // `Upcasting` is an `EventType` exactly when `olderVersion` is 1, which is the case the condition picks
      val declared =
        if olderVersion == 1 then EventType(name, version, schema, all, selectors, description, erased = Nil)
        else Evolving[N, A, T, K, P](name, version, schema, all, selectors, description)
      declared.asInstanceOf[Upcasting[N, A, T, K, P]]

  /** Proof that the tag type named `S` is among the tag types `T` an event type carries. */
  @implicitNotFound("The event type doesn't carry ${S} as a tag, so it can't erase it: it carries ${T}")
  sealed trait Carries[T, S]

  object Carries:
    given [T, S] => (S <:< T) => Carries[T, S] = new Carries[T, S] {}

  /** Proof that the version `K` is the one right before the version `V`. */
  final class Precedes[K <: Int, V <: Int] @publicInBinary private[EventType] ()

  object Precedes:
    inline given [K <: Int, V <: Int] => Precedes[K, V] =
      inline if constValue[K] + 1 == constValue[V] then new Precedes[K, V]
      else
        error(
          "Version " + constValue[ToString[K]] + " isn't the one before version " + constValue[ToString[V]] +
            ": older versions are declared newest first, down to 1"
        )

  /** Proof that the version `V` is a positive literal. */
  @implicitNotFound("A version is a positive literal, but ${V} isn't")
  sealed trait Positive[V <: Int]

  object Positive:
    given [V <: Int] => (@unused positive: scala.compiletime.ops.int.>[V, 0] =:= true) => Positive[V] =
      new Positive[V] {}

    /** The proof for a version that was proven when the declaration it is copied from was made. Only the
      * [[BuiltReadModel]] copies one, so it goes with it (#167).
      */
    private[grimm] def proven[V <: Int]: Positive[V] = new Positive[V] {}

  /** The older version `version`, its reader, its upcaster to the next version, and the metadata the upcaster reads, if
    * it reads the envelope.
    */
  final private[grimm] class Upcast(
      val version: Int,
      val reader: Json.Reader[Any],
      val upcaster: (Any, Recorded[Any]) => Any,
      val metadata: Option[Metadata[?]]
  )

  /** How stored data of one version is read: decoded by `reader` as that version's `Stored` data, then upcast to the
    * current version's `A`, reading the envelope it was stored with.
    */
  sealed abstract private[grimm] class Reading[A]:
    type Stored

    val reader: Json.Reader[Stored]

    def upcast(data: Stored, recorded: Recorded[Any]): A

  object Reading:
    private[grimm] def apply[S, A](schema: Json.Reader[S], upcaster: (S, Recorded[Any]) => A): Reading[A] =
      new Reading[A]:
        override type Stored = S
        override val reader: Json.Reader[S] = schema
        override def upcast(data: S, recorded: Recorded[Any]): A = upcaster(data, recorded)

  // The chain ends at the version before the current one, whose upcaster returns the current version's data `A`
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def upcast[A](chain: List[Upcast], data: Any, recorded: Recorded[Any]): A =
    chain.foldLeft(data)((data, upcast) => upcast.upcaster(data, recorded)).asInstanceOf[A]

/** An event a decision emits, before the runtime gives it an id, a time recorded and the metadata. Covariant in its
  * type's name, so a `List[Emitted["Registered"]]` is a list of events of the types a command may emit.
  */
sealed abstract class Emitted[+N <: String]:
  type Data

  val eventType: EventType[? <: N, Data, ?]

  val data: Data

  def tags: List[Tag] = eventType.tagsOf(data)

object Emitted:
  def apply[N <: String, A](emittedType: EventType[N, A, ?], value: A): Emitted[N] = new Emitted[N]:
    override type Data = A
    override val eventType: EventType[N, A, ?] = emittedType
    override val data: A = value
