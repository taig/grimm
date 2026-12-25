package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

/** Examples of submitting a session's abstract and recording its translations. */
object AbstractScenarios:
  import RegistrationScenarios.{byAda, devconf, grace, keynote}
  import SessionScenarios.organized

  val draft: String = "Why event sourcing keeps every fact."
  val revised: String = "Why event sourcing keeps every fact, and how to forget one."

  def submitted(text: String): AbstractSubmitted = AbstractSubmitted(keynote, devconf, text, hashOf(text))

  def translated(text: String): AbstractTranslated =
    AbstractTranslated(keynote, hashOf(text), language = "de", s"Übersetzt: $text")

  def recording(text: String): RecordTranslation =
    RecordTranslation(keynote, hashOf(text), language = "de", s"Übersetzt: $text")

  val commands: List[Scenario.Command] = List(
    scenario(submitAbstract, "The chair submits a session's abstract, known by the hash of its text")
      .givenEvents(organized*)
      .when(SubmitAbstract(devconf, keynote, draft), byAda)
      .thenAccepted(List(abstractSubmitted(submitted(draft)))),
    scenario(submitAbstract, "Only the chair submits an abstract")
      .givenEvents(organized*)
      .when(SubmitAbstract(devconf, keynote, draft), Author(user = Some(grace)))
      .thenRejected(Chairing.NotChair),
    scenario(recordTranslation, "A translation of the current abstract is recorded")
      .givenEvents(abstractSubmitted(submitted(draft)))
      .when(recording(draft), Author(user = None))
      .thenAccepted(List(abstractTranslated(translated(draft)))),
    scenario(recordTranslation, "A translation of an abstract that changed since is rejected")
      .givenEvents(abstractSubmitted(submitted(draft)), abstractSubmitted(submitted(revised)))
      .when(recording(draft), Author(user = None))
      .thenRejected(AbstractChanged),
    scenario(recordTranslation, "A translation recorded already for the hash records nothing, as when delivered again")
      .givenEvents(abstractSubmitted(submitted(draft)), abstractTranslated(translated(draft)))
      .when(recording(draft), Author(user = None))
      .thenAccepted(Nil)
  )

  /** What the translator answers for `text`. */
  def translation(text: String): Translation = Translation(s"Übersetzt: $text")

  val reactions: List[Scenario.Reaction] = List(
    scenario(translateAbstract, "A submitted abstract is translated into German, and the translation recorded")
      .when(abstractSubmitted(submitted(draft)), byAda)
      .answering(TranslationRequest(draft, "de"), translation(draft))
      .thenIssued(TranslationRequest(draft, "de"), List(abstractTranslated(translated(draft))), Author(user = None)),
    scenario(translateAbstract, "An abstract submitted again with a text translated already records nothing more")
      .givenEvents(abstractSubmitted(submitted(draft)), abstractTranslated(translated(draft)))
      .when(abstractSubmitted(submitted(draft)), byAda)
      .answering(TranslationRequest(draft, "de"), translation(draft))
      .thenIssued(TranslationRequest(draft, "de"), Nil, Author(user = None)),
    scenario(translateAbstract, "A translator that doesn't answer stops the automation at the abstract")
      .when(abstractSubmitted(submitted(draft)), byAda)
      .thenUnanswered(TranslationRequest(draft, "de"))
  )
