package io.taig.grimm.store

import cats.Monad
import cats.data.NonEmptyList
import cats.effect.Sync
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import fs2.Chunk
import io.circe.Json
import io.circe.JsonObject
import io.circe.parser
import io.taig.grimm.KeyOrder
import io.taig.grimm.Personal
import io.taig.grimm.Tag

import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.UUID
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

/** The passes between a personal value's plaintext form, which its schema writes and reads, and the envelope a store
  * keeps, which holds no plaintext:
  *
  * {{{
  * {"$personal": {"subject": "User:42", "value": …}}                                     plaintext, revealed
  * {"$personal": {"subject": "User:42"}}                                                 plaintext, shredded
  * {"$personal": {"format": 1, "subject": "User:42", "nonce": …, "ciphertext": …}}       stored, revealed
  * {"$personal": {"format": 1, "subject": "User:42"}}                                    stored, shredded
  * }}}
  *
  * A value is encrypted with AES-256-GCM under its subject's key, with a random 96-bit nonce, and the event's id and
  * the subject's tag as associated data, so a ciphertext only ever decrypts in the event and for the subject it was
  * written for. [[EventModel#validate]] keeps `$personal` to personal values, never nested and never in metadata, so
  * every object holding it in an event's data is one, and the passes never look inside one.
  */
private[grimm] object Encryption:
  /** The format of the envelope a store keeps. */
  val Format: Int = 1

  /** The reveal pass: a batch of stored events with every personal value in its plaintext form, decrypted or shredded,
    * fetching the keys of the whole batch at once. The store runs every batch it folds through it, never caching a key
    * from one batch to the next, so a key destroyed in between shreds the next batch.
    */
  type Reveal[F[_]] = Chunk[StoredEvent] => F[Chunk[StoredEvent]]

  private val Algorithm: String = "AES/GCM/NoPadding"
  private val NonceSize: Int = 12
  private val TagBits: Int = 128

  /** `events` with every personal value encrypted under its subject's key, created for the subjects that have none yet.
    * A personal value whose subject isn't among its event's tags is a [[Defect.ForeignSubject]], and one of an erased
    * subject a [[Defect.Erased]], both raised in `F`. A shredded value is kept shredded, and needs no key.
    */
  def seal[F[_]](keys: KeyStore[F], random: SecureRandom[F])(events: NonEmptyList[NewEvent])(using
      F: Sync[F]
  ): F[NonEmptyList[NewEvent]] =
    for
      written <- events.traverse(event => nodes(event.data).traverse(owned(event, _)))
      subjects = written.toList.flatten.collect { case (subject, Some(_)) => subject }.toSet
      found <- if subjects.isEmpty then F.pure(Map.empty[Tag, Key]) else keys.createOrGet(subjects)
      encrypted <- events.traverse: event =>
        rewrite(event.data): node =>
          parseWritten(node)
            .liftTo[F](malformed)
            .flatMap:
              case (subject, None)        => F.pure(stored(Kept.Shredded(subject)))
              case (subject, Some(value)) =>
                for
                  nonce <- random.nextBytes(NonceSize)
                  ciphertext <- F.delay(encrypt(found(subject), nonce, associated(event.id, subject), value))
                yield stored(Kept.Sealed(subject, nonce, ciphertext))
        .map(data => event.copy(data = data))
    yield encrypted

  /** `events` with every personal value in its plaintext form: decrypted under its subject's key, or shredded if the
    * key store holds the subject's tombstone. Fetches the keys of the whole batch at once. A subject with neither key
    * nor tombstone is a [[Defect.MissingKey]], and an envelope that doesn't decrypt a [[Defect.Undecipherable]], both
    * raised in `F`.
    */
  def reveal[F[_]](keys: KeyStore[F])(events: Chunk[StoredEvent])(using F: Sync[F]): F[Chunk[StoredEvent]] =
    def unknown(event: StoredEvent) = Defect.Undecipherable(event.position, "an envelope isn't one Grimm writes")
    events
      .traverse(event => nodes(event.data).traverse(parseStored(_).toRight(unknown(event))))
      .liftTo[F]
      .map(_.toList.flatten.collect { case Kept.Sealed(subject, _, _) => subject }.toSet)
      .flatMap(subjects => if subjects.isEmpty then F.pure(Map.empty[Tag, KeyStore.Entry]) else keys.get(subjects))
      .flatMap: found =>
        events.traverse: event =>
          rewrite(event.data): node =>
            parseStored(node)
              .liftTo[F](unknown(event))
              .flatMap:
                case Kept.Shredded(subject)                  => F.pure(written(subject, None))
                case Kept.Sealed(subject, nonce, ciphertext) =>
                  found.get(subject) match
                    case Some(KeyStore.Entry.Present(key)) =>
                      F.delay(decrypt(key, nonce, associated(event.id, subject), ciphertext))
                        .adaptError(_ => Defect.Undecipherable(event.position, s"the value of ${subject.show}"))
                        .map(value => written(subject, Some(value)))
                    case Some(KeyStore.Entry.Tombstone) => F.pure(written(subject, None))
                    case None                           => F.raiseError(Defect.MissingKey(subject))
          .map(data => event.copy(data = data))

  /** A personal value as a store keeps it. */
  private enum Kept:
    /** Encrypted under `subject`'s key with `nonce`. */
    case Sealed(subject: Tag, nonce: Array[Byte], ciphertext: Array[Byte])

    /** Shredded: only the subject. */
    case Shredded(subject: Tag)

  private val malformed: Throwable = IllegalStateException("A personal value isn't in the form its schema writes")

  /** `node`'s subject and its value, unless it is shredded, if it is in the form its schema writes. */
  private def parseWritten(node: JsonObject): Option[(Tag, Option[Json])] =
    node("subject").flatMap(_.asString).map(subject => Tag.parse(subject) -> node("value"))

  /** A value of `subject` in the form its schema writes, without its value if it is shredded. */
  private def written(subject: Tag, value: Option[Json]): Json =
    Json.obj(
      Personal.Field -> Json.fromFields(("subject" -> Json.fromString(subject.show)) :: value.map("value" -> _).toList)
    )

  /** `node`'s subject and value, checked to be one of `event`'s tags. */
  private def owned[F[_]](event: NewEvent, node: JsonObject)(using F: Sync[F]): F[(Tag, Option[Json])] =
    parseWritten(node)
      .liftTo[F](malformed)
      .flatTap((subject, _) =>
        F.raiseUnless(event.tags.contains(subject))(Defect.ForeignSubject(event.eventType, subject))
      )

  /** `node` as a store keeps it, if it is an envelope of the format Grimm writes. */
  private def parseStored(node: JsonObject): Option[Kept] =
    val decoder = Base64.getDecoder
    for
      _ <- node("format").flatMap(_.asNumber).flatMap(_.toInt).filter(_ == Format)
      subject <- node("subject").flatMap(_.asString).map(Tag.parse)
      kept <- (node("nonce").flatMap(_.asString), node("ciphertext").flatMap(_.asString)) match
        case (None, None)                    => Some(Kept.Shredded(subject))
        case (Some(nonce), Some(ciphertext)) =>
          Either
            .catchNonFatal(Kept.Sealed(subject, decoder.decode(nonce), decoder.decode(ciphertext)))
            .toOption
        case _ => None
    yield kept

  /** The envelope a store keeps of `kept`, its keys in [[KeyOrder]] like those of every object a store keeps. */
  private def stored(kept: Kept): Json =
    val encoder = Base64.getEncoder
    val (subject, encrypted) = kept match
      case Kept.Sealed(subject, nonce, ciphertext) =>
        subject -> List(
          "nonce" -> Json.fromString(encoder.encodeToString(nonce)),
          "ciphertext" -> Json.fromString(encoder.encodeToString(ciphertext))
        )
      case Kept.Shredded(subject) => subject -> Nil
    val fields = List("format" -> Json.fromInt(Format), "subject" -> Json.fromString(subject.show)) ++ encrypted
    KeyOrder(Json.obj(Personal.Field -> Json.fromFields(fields)))

  /** What a ciphertext is bound to: the event it is written in and the subject it belongs to. */
  private def associated(id: UUID, subject: Tag): Array[Byte] =
    s"$id/${subject.show}".getBytes(StandardCharsets.UTF_8)

  private def encrypt(key: Key, nonce: Array[Byte], associated: Array[Byte], value: Json): Array[Byte] =
    val cipher = Cipher.getInstance(Algorithm)
    cipher.init(Cipher.ENCRYPT_MODE, SecretKeySpec(key.toArray, "AES"), GCMParameterSpec(TagBits, nonce))
    cipher.updateAAD(associated)
    cipher.doFinal(value.noSpaces.getBytes(StandardCharsets.UTF_8))

  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  private def decrypt(key: Key, nonce: Array[Byte], associated: Array[Byte], ciphertext: Array[Byte]): Json =
    val cipher = Cipher.getInstance(Algorithm)
    cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(key.toArray, "AES"), GCMParameterSpec(TagBits, nonce))
    cipher.updateAAD(associated)
    parser.parse(String(cipher.doFinal(ciphertext), StandardCharsets.UTF_8)).fold(throw _, identity)

  /** The inner object of every personal value in `json`. */
  private def nodes(json: Json): List[JsonObject] = json.arrayOrObject(
    Nil,
    _.toList.flatMap(nodes),
    node => node(Personal.Field).flatMap(_.asObject).fold(node.values.toList.flatMap(nodes))(List(_))
  )

  /** `json` with every personal value replaced by what `replacement` makes of its inner object. */
  private def rewrite[F[_]: Monad](json: Json)(replacement: JsonObject => F[Json]): F[Json] = json.arrayOrObject(
    json.pure[F],
    _.traverse(rewrite(_)(replacement)).map(Json.fromValues),
    node =>
      node(Personal.Field)
        .flatMap(_.asObject)
        .fold(node.traverse(rewrite(_)(replacement)).map(Json.fromJsonObject))(replacement)
  )
