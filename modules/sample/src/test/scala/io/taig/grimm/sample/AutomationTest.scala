package io.taig.grimm.sample

import cats.effect.Resource
import io.taig.grimm.Personal.Revealed
import io.taig.grimm.Reaction
import io.taig.grimm.store.Settled
import io.taig.grimm.store.Store
import io.taig.grimm.store.memory.*
import io.taig.grimm.store.postgres.*
import zio.Ref
import zio.Task
import zio.ZIO
import zio.durationInt
import zio.interop.catz.*
import zio.test.*

/** The sample's automations end to end, where one step of a reaction scenario can't show it: a registration mails one
  * confirmation however often the runners settle, and none once that failed for a day, a cancelled session mails
  * everyone who held a seat in it once, and an abstract that changes before or during the paid call is translated once,
  * in its final version. The mail server and the translator are fakes that record what they were asked.
  */
object AutomationTest extends ZIOSpecDefault:
  import AbstractScenarios.*
  import AgendaScenarios.adaSignedUp
  import RegistrationScenarios.*

  val graceSignedUp: UserSignedUp = UserSignedUp(
    grace,
    IdentityId("google|grace"),
    Revealed(grace, "Grace"),
    Revealed(grace, "grace@example.com")
  )

  /** What fails a test if it is called: a port the test doesn't expect to be called. */
  def unexpected[Q, R](port: String): Q => Task[R] = _ => ZIO.fail(IllegalStateException(s"$port was called"))

  /** A fake of `port`'s handler that answers with `answer` and records every request it gets. */
  def recording[Q, R](answer: Q => Task[R]): Task[(Ref[List[Q]], Q => Task[R])] =
    Ref.make(List.empty[Q]).map(requests => requests -> (request => requests.update(_ :+ request) *> answer(request)))

  /** The ports of the conference for a test that expects nothing but mails, which `mail` answers. */
  def mailing(mail: Mailer.Handler[Task]) = (
    Mailer = mail,
    Transcriber = unexpected[TranscriptionRequest, Transcript]("Transcriber"),
    Translator = unexpected[TranslationRequest, Translation]("Translator")
  )

  def translate(request: TranslationRequest): Task[Translation] =
    ZIO.succeed(translation(request.text))

  def automations(acquire: Resource[Task, Store[Task, conferenceModel.type]]): Spec[Any, Throwable] =
    suite("automations")(
      test("one registration mails exactly one confirmation, to the address the user signed up with"):
        acquire.use: store =>
          for
            (mails, mail) <- recording[Mail, Unit](_ => ZIO.unit)
            _ <- store.seed(byAda)(
              userSignedUp(adaSignedUp),
              conferencePublished(ConferencePublished(devconf)),
              sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10))
            )
            _ <- store.execute(registerForSession)(register, byAda)
            first <- store.settle(mailing(mail))
            second <- store.settle(mailing(mail))
            sent <- mails.get
          yield assertTrue(sent.map(_.to) == List("ada@example.com"), List(first, second).forall(_ == Settled(Nil)))
      ,
      test("a user erased before the mail goes out is sent nothing, as their address reads shredded"):
        acquire.use: store =>
          for
            (mails, mail) <- recording[Mail, Unit](_ => ZIO.unit)
            _ <- store.seed(byAda)(
              userSignedUp(adaSignedUp),
              conferencePublished(ConferencePublished(devconf)),
              sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10))
            )
            _ <- store.execute(registerForSession)(register, byAda)
            _ <- store.execute(eraseUser)(UserErased(ada), byAda)
            settled <- store.settle(mailing(mail))
            sent <- mails.get
          yield assertTrue(sent.isEmpty, settled == Settled(Nil))
      ,
      test("cancelling a session mails everyone who holds a seat in it once, by the conference that the session names"):
        acquire.use: store =>
          for
            (mails, mail) <- recording[Mail, Unit](_ => ZIO.unit)
            _ <- store.seed(byAda)(
              userSignedUp(adaSignedUp),
              userSignedUp(graceSignedUp),
              conferenceCreated(ConferenceScenarios.created),
              chairAppointed(ChairAppointed(devconf, ada)),
              conferencePublished(ConferencePublished(devconf)),
              sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10))
            )
            _ <- store.execute(registerForSession)(register, byAda)
            _ <- store.execute(registerForSession)(RegisterForSession(grace, keynote, devconf), byAda)
            _ <- store.execute(cancelSession)(CancelSession(keynote), byAda)
            first <- store.settle(mailing(mail))
            second <- store.settle(mailing(mail))
            sent <- mails.get
          yield assertTrue(
            sent.filter(_.subject == CancellationScenarios.apology.subject) ==
              List(CancellationScenarios.apology, CancellationScenarios.apology.copy(to = "grace@example.com")),
            List(first, second).forall(_ == Settled(Nil))
          )
      ,
      test("a confirmation that can't be mailed for a day is given up, while a cancellation is announced for good"):
        acquire.use: store =>
          for
            (mails, mail) <- recording[Mail, Unit](_ => ZIO.fail(IllegalStateException("The mail server is down")))
            _ <- store.seed(byAda)(
              userSignedUp(adaSignedUp),
              conferenceCreated(ConferenceScenarios.created),
              chairAppointed(ChairAppointed(devconf, ada)),
              conferencePublished(ConferencePublished(devconf)),
              sessionScheduled(SessionScheduled(keynote, devconf, morning, capacity = 10))
            )
            _ <- store.execute(registerForSession)(register, byAda)
            _ <- store.execute(cancelSession)(CancelSession(keynote), byAda)
            settled <- ZIO.foreach(List(0.hours, 23.hours, 1.hour, 24.hours)): later =>
              TestClock.adjust(later) *> store.settle(mailing(mail)).map(_.failed.size)
            sent <- mails.get
            announcements = sent.count(_ == CancellationScenarios.apology)
          yield assertTrue(settled == List(2, 2, 2, 1), announcements == 4, sent.size - announcements == 3)
      ,
      test("an abstract that changed before the paid call is skipped, so only the current one is translated"):
        acquire.use: store =>
          for
            (requests, translator) <- recording(translate)
            _ <- store
              .seed(byAda)(conferenceCreated(ConferenceScenarios.created), chairAppointed(ChairAppointed(devconf, ada)))
            _ <- store.execute(submitAbstract)(SubmitAbstract(devconf, keynote, draft), byAda)
            _ <- store.execute(submitAbstract)(SubmitAbstract(devconf, keynote, revised), byAda)
            stale <- store.step(translateAbstract, (Translator = translator))
            current <- store.step(translateAbstract, (Translator = translator))
            asked <- requests.get
          yield assertTrue(
            stale == Reaction.Skipped(None),
            current match
              case Reaction.Issued(Some(TranslationRequest(`revised`, "de")), List(event)) =>
                event.data == translated(revised)
              case _ => false
            ,
            asked == List(TranslationRequest(revised, "de"))
          )
      ,
      test("an abstract that changes during the call drops the translation, and the new one is translated in turn"):
        acquire.use: store =>
          // The chair submits the final abstract while the translator works on the draft
          val racing = (request: TranslationRequest) =>
            ZIO
              .when(request.text == draft)(
                store.execute(submitAbstract)(SubmitAbstract(devconf, keynote, revised), byAda)
              )
              .zipRight(translate(request))
          for
            (requests, translator) <- recording(racing)
            _ <- store
              .seed(byAda)(conferenceCreated(ConferenceScenarios.created), chairAppointed(ChairAppointed(devconf, ada)))
            _ <- store.execute(submitAbstract)(SubmitAbstract(devconf, keynote, draft), byAda)
            dropped <- store.step(translateAbstract, (Translator = translator))
            current <- store.step(translateAbstract, (Translator = translator))
            asked <- requests.get
          yield assertTrue(
            dropped == Reaction.Dropped(Some(TranslationRequest(draft, "de")), AbstractChanged),
            current match
              case Reaction.Issued(Some(TranslationRequest(`revised`, "de")), List(event)) =>
                event.data == translated(revised)
              case _ => false
            ,
            asked == List(TranslationRequest(draft, "de"), TranslationRequest(revised, "de"))
          )
    )

  override val spec: Spec[TestEnvironment, Any] = suite("AutomationTest")(
    suite("memory")(automations(Store.memory[Task](conferenceModel))),
    suite("postgres")(automations(Resource.eval(TestPostgres.fresh).flatMap(Store.postgres[Task](conferenceModel, _))))
      @@ TestAspect.tag("postgres")
  )
