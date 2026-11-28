package io.taig.grimm.store

import cats.data.NonEmptyList
import cats.effect.Resource
import cats.effect.Sync
import cats.effect.std.SecureRandom
import cats.syntax.all.*
import io.taig.grimm.Command
import io.taig.grimm.Emitted
import io.taig.grimm.Event
import io.taig.grimm.EventModel
import io.taig.grimm.Interpreter
import io.taig.grimm.Metadata
import io.taig.grimm.Position
import io.taig.grimm.Rejected
import io.taig.grimm.Supply
import io.taig.otter.JsonCirce
import io.taig.otter.codec.JsonTextDecoder

import java.time.Instant
import scala.NamedTuple.AnyNamedTuple
import scala.annotation.implicitNotFound

/** The typed store of the event model `X` over a [[Backend]]: everything the application does with its events goes
  * through the model's declarations, which encode, decode and derive the tags. There is no raw append or read.
  */
final class Store[F[_], X <: EventModel[?, ?, ?, ?]] private (
    model: EventModel[?, ?, ?, ?],
    backend: Backend[F],
    settings: Store.Settings,
    ids: Ids[F]
)(using F: Sync[F]):
  /** Executes `command` with `input` and the caller's `metadata`: reads the command's decision model up to the head,
    * decides, and appends on the condition that nothing it read changed since. On a conflict it reads and decides
    * again, with the same supplied values, up to [[Store.Settings.retries]] times.
    *
    * Compiles only for a command of this store's event model. Rejections and conflicts are values; only infrastructure
    * failures and [[Defect]]s are raised in `F`.
    */
  def execute[N <: String, I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[N, I, Rep, S, E, Rej, Sup, M]
  )(using
      Store.Executes[X, Command[N, I, Rep, S, E, Rej, Sup, M]]
  )(input: I, metadata: M): F[Either[Rej | Conflict, Accepted[Rep, M]]] =
    supply(command).flatMap(run(command)(input, _, metadata))

  /** Executes `command` with the `supplied` values pinned, as a scenario does. */
  private[grimm] def run[I, Rep, S, E <: String, Rej <: Rejected[String], Sup <: AnyNamedTuple, M](
      command: Command[?, I, Rep, S, E, Rej, Sup, M]
  )(input: I, supplied: Sup, metadata: M): F[Either[Rej | Conflict, Accepted[Rep, M]]] =
    val query = Interpreter.query(command)(input)

    def attempt(number: Int): F[Either[Rej | Conflict, Accepted[Rep, M]]] =
      for
        head <- backend.head
        events <- query.fold(F.pure(List.empty[Event[Any, M]])): query =>
          backend.read(query, after = Position.start, upTo = head).evalMap(decode(command.metadata)).compile.toList
        result <- Interpreter.decide(command)(input, supplied, metadata, events) match
          case Left(rejection) => F.pure(Left(rejection))
          case Right(accept)   =>
            NonEmptyList.fromList(accept.events) match
              // Nothing to append, so nothing to guard: the command is decided at the head it read
              case None          => F.pure(Right(Accepted(accept.reply, Nil, head)))
              case Some(emitted) =>
                append(command.metadata, metadata, emitted, query.map(AppendCondition(_, head))).flatMap:
                  case Right(envelopes) =>
                    F.pure(Right(Accepted(accept.reply, envelopes.toList, envelopes.last.position)))
                  case Left(Backend.Conflict) =>
                    if number <= settings.retries then attempt(number + 1) else F.pure(Left(Conflict(number)))
      yield result

    attempt(number = 1)

  /** Appends `events` of the event model's event set with `metadata`, as one unconditional batch that no decision
    * guards: the history a test starts from. They are encoded, tagged and stamped like every other append.
    */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  def seed(metadata: EventModel.Meta[X])(events: Emitted[EventModel.EventTypeNames[X] & String]*): F[Unit] =
    // `model` is the `X` this store was acquired with, whose metadata is `Meta[X]`
    seed(model.events.metadata.asInstanceOf[Metadata[EventModel.Meta[X]]], events.toList.map(_ -> metadata))

  /** Appends `events`, each with its own metadata, as one unconditional batch, as a scenario's history is. */
  private[grimm] def seed[M](schema: Metadata[M], events: List[(Emitted[String], M)]): F[Unit] =
    // An empty append never reaches the backend
    NonEmptyList
      .fromList(events)
      .traverse_ : batch =>
        batch
          .traverse((event, metadata) => stamp(schema, metadata, event))
          .flatMap(backend.append(_, condition = None))

  /** Encodes `events` through their event types, stamps each with an id, the time recorded and `metadata`, and appends
    * them on `condition`, returning their envelopes.
    */
  private def append[M](
      schema: Metadata[M],
      metadata: M,
      events: NonEmptyList[Emitted[String]],
      condition: Option[AppendCondition]
  ): F[Either[Backend.Conflict, NonEmptyList[Event[Any, M]]]] =
    events
      .traverse(stamp(schema, metadata, _))
      .flatMap: stamped =>
        backend
          .append(stamped, condition)
          .map(_.map: positions =>
            events.zip(stamped).zip(positions).map { case ((event, row), position) =>
              Event(row.id, row.eventType, event.data, row.tags, position, row.recorded, metadata)
            })

  private def stamp[M](schema: Metadata[M], metadata: M, event: Emitted[String]): F[NewEvent] =
    (ids.next, now).mapN: (id, recorded) =>
      NewEvent(
        id = id,
        eventType = event.eventType.name,
        version = event.eventType.version,
        tags = event.tags,
        data = JsonCirce.encoder(event.eventType.schema)(event.data),
        metadata = JsonCirce.encoder(schema.schema)(metadata),
        recorded = recorded
      )

  /** A stored event as the interpreter receives it: decoded through its event type, with its stored tags. */
  private def decode[M](schema: Metadata[M])(event: StoredEvent): F[Event[Any, M]] =
    val decoded = for
      eventType <- model.events.find(event.eventType).toRight(s"The event set has no event type ${event.eventType}")
      _ <- Either.cond(
        event.version == eventType.version,
        (),
        s"${event.eventType} has no version ${event.version}, only ${eventType.version}"
      )
      data <- JsonCirce.decoder(eventType.schema).decodeJson(event.data).leftMap(_.getMessage)
      metadata <- JsonCirce.decoder(schema.schema).decodeJson(event.metadata).leftMap(_.getMessage)
    yield Event(event.id, event.eventType, data, event.tags, event.position, event.recorded, metadata)
    F.fromEither(decoded.leftMap(Defect.Undecodable(event.position, _)))

  /** The clock's time. `Clock#realTimeInstant` exists on the JVM only. */
  private def now: F[Instant] = F.realTime.map(time => Instant.EPOCH.plusNanos(time.toNanos))

  /** The values the runtime supplies to `command`, minted once per execution so every retry decides with the same. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
  private def supply[Sup <: AnyNamedTuple](command: Command[?, ?, ?, ?, ?, ?, Sup, ?]): F[Sup] =
    command.supplies
      .traverse[F, Any]:
        case (_, _: Supply.Now)             => now.widen
        case (name, fresh: Supply.Fresh[?]) =>
          ids.next.flatMap: id =>
            JsonTextDecoder
              .decode(fresh.schema, id.toString)
              .fold(violations => F.raiseError(Defect.Unsuppliable(name, violations.toString)), F.pure)
      // A named tuple is a tuple at run time, its values in the order `supplies` declared them
      .map(values => Tuple.fromArray(values.toArray[Any]).asInstanceOf[Sup])

object Store:
  /** Operational settings, which are kept out of the event model. */
  final case class Settings(retries: Int)

  object Settings:
    /** Three retries, so a command makes up to four attempts. */
    val default: Settings = Settings(retries = 3)

  /** The store of `model` over `backend`. Refuses an event model that [[EventModel#validate]] finds violations in,
    * before it acquires the backend.
    */
  def apply[F[_]](using
      F: Sync[F]
  )[X <: EventModel[?, ?, ?, ?] & Singleton](
      model: X,
      backend: Resource[F, Backend[F]],
      settings: Settings = Settings.default
  ): Resource[F, Store[F, X]] =
    NonEmptyList.fromList(model.validate) match
      case Some(violations) => Resource.raiseError[F, Store[F, X], Throwable](Defect.InvalidModel(violations))
      case None             =>
        for
          backend <- backend
          random <- Resource.eval(SecureRandom.javaSecuritySecureRandom[F])
        yield new Store(model, backend, settings, Ids(random))

  /** Proof that `C` is one of the commands of the event model `X`. */
  @implicitNotFound("${C} isn't a command of the event model ${X}")
  sealed trait Executes[X, C]

  object Executes:
    given [X, C] => (C <:< Tuple.Union[EventModel.Commands[X]]) => Executes[X, C] = new Executes[X, C] {}
