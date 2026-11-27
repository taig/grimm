// SKETCH — does not compile. How an application wires Grimm in: one store, plain request handlers, runners.

package sample.app

import io.taig.grimm.*
import io.taig.grimm.store.*
import io.taig.grimm.store.postgres.Postgres
import sample.*
import zio.*
import zio.interop.catz.*

// ─── Acquiring the store ────────────────────────────────────────────────────────────────────────────────────────────
//
// Production and tests differ in this one line. Acquire validates the event model, applies Grimm's own tables, builds
// any new read model version and registers every runner at the head. When it returns, the store is ready to serve.

def production(config: Postgres.Config): RIO[Scope, Store[Task, conference.type]] =
  Store.postgres(conference, config, settings = Store.Settings(retries = 3), signals = Signals.log)

def inMemory: RIO[Scope, Store[Task, conference.type]] =
  Store.memory(conference) // same guarantees: lock, positions, conflicts, AES-GCM, upcasting, lookups

// ─── Request handlers ───────────────────────────────────────────────────────────────────────────────────────────────
//
// ✂️ No `Lift`: `execute` returns `Task[Either[E, Accepted[R]]]`. Infrastructure failures stay in `Task`; everything
// the domain decides is a typed value.

enum Response:
  case Created(id: Any, body: Any)
  case Ok(body: Any)
  case Unprocessable(reason: String)
  case Busy

final class Handlers(store: Store[Task, conference.type]):
  def register(user: UserId, request: RegisterForSession): Task[Response] =
    store.execute(registerForSession)(request, Author(Some(user))).flatMap:
      // Inline read model: the agenda already holds the new registration when `execute` returns
      case Right(accepted) => store.get(MyAgenda, user).map(agenda => Response.Created(accepted.reply, agenda))
      case Left(ScheduleOverlap(other)) => ZIO.succeed(Response.Unprocessable(s"Overlaps session $other"))
      case Left(rejected: Rejected[?]) => ZIO.succeed(Response.Unprocessable(rejected.name))
      // Lost the race `retries` times: not a domain answer, so it isn't a rejection
      case Left(Conflict(_)) => ZIO.succeed(Response.Busy)

  def schedule(conference: ConferenceId, cursor: Option[Cursor]): Task[Response] =
    store.lookup(PublicSchedule.byConference)(conference, false, page = Page(size = 20, after = cursor))
      .map(Response.Ok(_))

  def signIn(request: SignIn): Task[Response] =
    store.execute(sample.signIn)(request, Author(None)).flatMap:
      case Right(accepted) => ZIO.succeed(Response.Ok(accepted.reply))
      case Left(Conflict(_)) => ZIO.succeed(Response.Busy)
  // ❓ IdentityTaken can never happen here (create-or-find reads the holder first), yet it is part of the result type
  // because the command emits a claim (README, point I).

  def cancel(user: UserId, cancel: CancelSession): Task[Response] =
    store.execute(cancelSession)(cancel, Author(Some(user))).flatMap:
      case Right(accepted) =>
        // Async read model: wait until it has caught up to this append, then read
        store.await(PublicSchedule, accepted.position) *>
          store.lookup(PublicSchedule.byConference)(cancel.conference, false, Page(size = 20)).map(Response.Ok(_))
      case Left(rejected: Rejected[?]) => ZIO.succeed(Response.Unprocessable(rejected.name))
      case Left(Conflict(_)) => ZIO.succeed(Response.Busy)

// ─── Runners ────────────────────────────────────────────────────────────────────────────────────────────────────────
//
// Async read models, the erasure runner and the automations run in their own resource. Ports are bound by name; an
// unbound port fails acquire (✂️ was a compile-time check). ✂️ Q-scope: one runner lock, so one node runs all runners.

def runners(store: Store[Task, conference.type], deepl: Translator.Handler[Task], smtp: Mailer.Handler[Task]): RIO[Scope, Unit] =
  store.runners(Translator -> deepl, Mailer -> smtp)
