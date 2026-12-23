package io.taig.grimm.sample

import cats.Monad
import cats.effect.Resource
import cats.syntax.all.*
import io.taig.grimm.Conflict
import io.taig.grimm.Rejected
import io.taig.grimm.store.Store
import io.taig.grimm.store.Timeout

import scala.collection.immutable.SortedMap

// Request handlers as an application without a server would write them: plain functions from a request to a response.

/** What registering for a session answers. */
enum RegistrationResponse:
  /** The new registration, and the user's agenda that already holds it. */
  case Created(registration: RegistrationId, agenda: SortedMap[SessionId, TimeSlot])

  /** The domain refused the registration, for the reason a rejection names. */
  case Refused(reason: String)

  /** Other registrations kept taking the seats being decided on. Trying again may succeed. */
  case Busy

/** Registers `user` for `session` of `conference` and answers with their agenda. My agenda is an inline read model, so
  * fetching it right after `execute` returns reads the registration the command just appended.
  */
def handleRegistration[F[_]: Monad](store: Store[F, conferenceModel.type])(
    user: UserId,
    session: SessionId,
    conference: ConferenceId
): F[RegistrationResponse] =
  store
    .execute(registerForSession)(RegisterForSession(user, session, conference), Author(user = Some(user)))
    .flatMap:
      case Right(accepted) =>
        store.get(MyAgenda, user).map(page => RegistrationResponse.Created(accepted.reply, page.sessions))
      case Left(Conflict(_))           => RegistrationResponse.Busy.pure[F].widen
      case Left(rejected: Rejected[?]) => RegistrationResponse.Refused(rejected.rejection.name).pure[F].widen

/** Every session `user` holds a seat in, as the public schedule shows it. The agenda names the sessions, and one call
  * fetches their entries, however many there are, all as of one moment. The public schedule is an async read model, so
  * a session it hasn't caught up with yet is there without a slot, as its projection starts.
  */
def handleAgenda[F[_]: Monad](store: Store[F, conferenceModel.type])(user: UserId): F[Map[SessionId, ScheduleEntry]] =
  store.get(MyAgenda, user).flatMap(page => store.getAll(PublicSchedule, page.sessions.keys))

/** What scheduling a session answers. */
enum SchedulingResponse:
  /** The new session, and the conference's schedule that already holds it: its sessions in the order of their slots. */
  case Scheduled(session: SessionId, schedule: List[SessionId])

  /** The session is scheduled, but the public schedule didn't show it in time. Asking for the schedule later will. */
  case Pending(session: SessionId)

  /** The domain refused to schedule the session, for the reason a rejection names. */
  case Refused(reason: String)

  /** Other commands kept changing the conference being decided on. Trying again may succeed. */
  case Busy

/** Schedules a session of `conference` for its chair `user`, and answers with the conference's schedule. The public
  * schedule is an async read model, so the handler awaits the position the command wrote before it looks the schedule
  * up, which then holds the new session.
  */
def handleScheduling[F[_]: Monad](store: Store[F, conferenceModel.type])(
    user: UserId,
    conference: ConferenceId,
    slot: TimeSlot,
    capacity: Int
): F[SchedulingResponse] =
  store
    .execute(scheduleSession)(ScheduleSession(conference, slot, capacity), Author(user = Some(user)))
    .flatMap:
      case Right(accepted) =>
        store
          .await(PublicSchedule, accepted.position)
          .flatMap:
            case Right(()) =>
              store
                .lookup(PublicSchedule.byConference)(conference)
                .map(rows => SchedulingResponse.Scheduled(accepted.reply, rows.map(_.key)))
            case Left(Timeout(_)) => SchedulingResponse.Pending(accepted.reply).pure[F].widen
      case Left(Conflict(_))           => SchedulingResponse.Busy.pure[F].widen
      case Left(rejected: Rejected[?]) => SchedulingResponse.Refused(rejected.rejection.name).pure[F].widen

/** Runs the store's runners, with the translator and the mail server the automations call, while the resource is in
  * use. It compiles only because both are bound: leaving one out is a build error, not a failure at startup.
  */
def runners[F[_]](
    store: Store[F, conferenceModel.type],
    translate: Translator.Handler[F],
    mail: Mailer.Handler[F]
): Resource[F, Unit] =
  store.runners((Translator = translate, Mailer = mail))
