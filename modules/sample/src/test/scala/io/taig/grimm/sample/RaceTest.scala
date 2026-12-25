package io.taig.grimm.sample

import io.taig.grimm.Held
import io.taig.grimm.scenario.BeforeAppend
import io.taig.grimm.store.Backend
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import zio.Ref
import zio.Task
import zio.ZIO
import zio.interop.catz.*
import zio.test.*

/** Commands that race: each time, another command's append lands between one command's read and its append, or, if its
  * first attempt is its last, right before it takes the store-wide lock and reads.
  */
object RaceTest extends ZIOSpecDefault:
  import RegistrationScenarios.*

  /** An in-memory backend that runs what `interleave` holds, once, right before the next append takes the store-wide
    * lock: after the reads of an attempt that doesn't hold the lock, and before those of one that does.
    */
  def interleaved(interleave: Ref[Task[Unit]]): Task[Backend.Factory[Task]] =
    MemoryDatabase.empty[Task].map(_.factory.map(BeforeAppend(_, interleave.getAndSet(ZIO.unit).flatten)))

  /** Ada registers for the keynote's only seat, while grace takes it right before ada's command appends. */
  def race(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        for
          _ <- store.seed(byAda)(
            conferencePublished(ConferencePublished(devconf)),
            sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 1))
          )
          _ <- interleave.set(
            store.execute(registerForSession)(RegisterForSession(grace, keynote, devconf), byAda).unit
          )
          result <- store.execute(registerForSession)(register, byAda)
        yield result
    yield result

  /** Two first sign-ins of one identity, the other landing right before this one appends. Gives the other's reply and
    * this one's result.
    */
  def signIns(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      other <- Ref.make(Option.empty[UserId])
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        val signingIn = store.execute(signIn)(UserScenarios.adaSignsIn, UserScenarios.nobody)
        for
          _ <- interleave.set(signingIn.flatMap(result => other.set(result.toOption.map(_.reply))))
          result <- signingIn
        yield result
      other <- other.get
    yield (other, result)

  /** Two vouchers with one code, the other issued right before this one is appended. The decision model doesn't read
    * vouchers, so only the constraint's guard notices. Gives the other's reply and this one's result.
    */
  def vouchers(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      other <- Ref.make(Option.empty[VoucherId])
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        val issuing = store.execute(issueVoucher)(IssueVoucher(devconf, VoucherScenarios.summer), byAda)
        for
          _ <- store.seed(byAda)(
            conferenceCreated(ConferenceScenarios.created),
            chairAppointed(ChairAppointed(devconf, ada))
          )
          _ <- interleave.set(issuing.flatMap(result => other.set(result.toOption.map(_.reply))))
          result <- issuing
        yield result
      other <- other.get
    yield (other, result)

  /** The two last administrators are both revoked: ada's revocation lands right before grace's is appended. The
    * decision model reads nothing, so only the constraint's guard notices.
    */
  def revocations(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        for
          _ <- store.seed(byAda)(
            administratorGranted(AdministratorGranted(ada)),
            administratorGranted(AdministratorGranted(grace))
          )
          _ <- interleave.set(store.execute(revokeAdministrator)(AdministratorRevoked(ada), byAda).unit)
          result <- store.execute(revokeAdministrator)(AdministratorRevoked(grace), byAda)
        yield result
    yield result

  /** The chair publishes the conference, while the speaker of its keynote is erased right before that appends. The
    * input names neither the session nor the speaker: the decision found both in the steps before.
    */
  def publications(settings: Store.Settings) =
    for
      interleave <- Ref.make[Task[Unit]](ZIO.unit)
      factory <- interleaved(interleave)
      result <- Store[Task](conferenceModel, factory, settings).use: store =>
        for
          _ <- store.seed(byAda)(
            conferenceCreated(ConferenceScenarios.created),
            chairAppointed(ChairAppointed(devconf, ada)),
            sessionScheduled(ScheduleScenarios.withLinus)
          )
          _ <- interleave.set(store.execute(eraseSpeaker)(SpeakerErased(SessionScenarios.linus), byAda).unit)
          result <- store.execute(publishConference)(PublishingScenarios.publish, byAda)
        yield result
    yield result

  /** Tests what each race ends in on a store with `settings`: the one that comes second is decided on the first. */
  def races(settings: Store.Settings): List[Spec[Any, Throwable]] = List(
    test("the release that comes second of the last two holders is rejected"):
      revocations(settings).map(result => assertTrue(result == Left(LastAdministrator.rejection(Held((), grace)))))
    ,
    test("the registration that comes second finds the session full"):
      race(settings).map(result => assertTrue(result == Left(SessionFull)))
    ,
    test("two first sign-ins of one identity make one user, whom the second one finds"):
      signIns(settings).map: (other, result) =>
        assertTrue(other.isDefined, result.map(_.reply) == Right(other.get), result.map(_.events) == Right(Nil))
    ,
    test("a claim the decision model doesn't read is rejected if a racing claim comes first"):
      vouchers(settings).map: (other, result) =>
        assertTrue(
          other.isDefined,
          result == Left(VoucherCodes.rejection(Held((VoucherScenarios.summer, devconf), other.get)))
        )
    ,
    test("a conference whose speaker is erased while it is published finds them missing"):
      publications(settings).map(result => assertTrue(result == Left(SpeakerMissing(keynote))))
  )

  override val spec: Spec[TestEnvironment, Any] = suite("RaceTest")(
    suite("A command that lost a race and decides again")(races(Store.Settings.default)*),
    suite("A command without retries, whose only attempt holds the store-wide lock")(
      races(Store.Settings(retries = 0))*
    )
  )
