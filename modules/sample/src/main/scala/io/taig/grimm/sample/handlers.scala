package io.taig.grimm.sample

import cats.Monad
import cats.syntax.all.*
import io.taig.grimm.Rejected
import io.taig.grimm.store.Conflict
import io.taig.grimm.store.Store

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
        store.get(MyAgenda, user).map(RegistrationResponse.Created(accepted.reply, _))
      case Left(Conflict(_))           => RegistrationResponse.Busy.pure[F].widen
      case Left(rejected: Rejected[?]) => RegistrationResponse.Refused(rejected.rejection.name).pure[F].widen
