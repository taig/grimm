package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.util.UUID

/** Examples of organizing a conference: its slug and its chair. */
object ConferenceScenarios:
  import RegistrationScenarios.{ada, byAda, devconf, grace, otherconf}

  val thirdconf: ConferenceId = ConferenceId(UUID.fromString("00000000-0000-0000-0000-00000000c0f3"))
  val carol: UserId = UserId(UUID.fromString("00000000-0000-0000-0000-0000000000a3"))

  val byGrace: Author = Author(user = Some(grace))

  /** The slug that `text` prints as. The scenarios only ever write valid slugs, so a mistake is a broken test. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  def slug(text: String): Slug = Slug.parse(text).fold(message => throw IllegalArgumentException(message), identity)

  /** The slug base `text`, written as validly as [[slug]]. */
  @SuppressWarnings(Array("scalafix:DisableSyntax.throw"))
  def base(text: String): BaseSlug =
    BaseSlug.parse(text).fold(message => throw IllegalArgumentException(message), identity)

  val created: ConferenceCreated = ConferenceCreated(devconf, slug("devconf"), "DevConf")

  val createDevconf: CreateConference = CreateConference("DevConf", base("devconf"))

  val commands: List[Scenario.Command] = List(
    scenario(createConference, "A conference takes the first ordinal of its slug base, chaired by its author")
      .when(createDevconf, byAda, (conference = devconf))
      .thenAccepted(List(conferenceCreated(created), chairAppointed(ChairAppointed(devconf, ada))), devconf),
    scenario(createConference, "A conference takes the next free ordinal of its slug base")
      .givenEvents(
        conferenceCreated(ConferenceCreated(otherconf, slug("devconf"), "DevConf")),
        conferenceCreated(ConferenceCreated(thirdconf, slug("devconf-2"), "DevConf")),
        conferenceCreated(ConferenceCreated(thirdconf, slug("kotlinconf"), "KotlinConf"))
      )
      .when(createDevconf, byAda, (conference = devconf))
      .thenAccepted(
        List(
          conferenceCreated(ConferenceCreated(devconf, slug("devconf-3"), "DevConf")),
          chairAppointed(ChairAppointed(devconf, ada))
        ),
        devconf
      ),
    scenario(createConference, "An ordinal that a rename to another base freed is taken again")
      .givenEvents(
        conferenceCreated(ConferenceCreated(otherconf, slug("devconf"), "DevConf")),
        conferenceCreated(ConferenceCreated(thirdconf, slug("devconf-2"), "DevConf")),
        conferenceRenamed(ConferenceRenamed(thirdconf, slug("devconf-2"), slug("kotlinconf")))
      )
      .when(createDevconf, byAda, (conference = devconf))
      .thenAccepted(
        List(
          conferenceCreated(ConferenceCreated(devconf, slug("devconf-2"), "DevConf")),
          chairAppointed(ChairAppointed(devconf, ada))
        ),
        devconf
      ),
    scenario(createConference, "Nobody creates a conference without signing in")
      .when(createDevconf, UserScenarios.nobody, (conference = devconf))
      .thenRejected(NotSignedIn),
    scenario(renameConference, "The chair renames the conference to a free slug")
      .givenEvents(conferenceCreated(created), chairAppointed(ChairAppointed(devconf, ada)))
      .when(RenameConference(devconf, slug("kotlinconf")), byAda)
      .thenAccepted(List(conferenceRenamed(ConferenceRenamed(devconf, slug("devconf"), slug("kotlinconf"))))),
    scenario(renameConference, "A slug that another conference holds rejects the rename, naming that conference")
      .givenEvents(
        conferenceCreated(created),
        chairAppointed(ChairAppointed(devconf, ada)),
        conferenceCreated(ConferenceCreated(otherconf, slug("kotlinconf"), "KotlinConf"))
      )
      .when(RenameConference(devconf, slug("kotlinconf")), byAda)
      .thenRejected(ConferenceSlug)(slug("kotlinconf"), otherconf),
    scenario(renameConference, "A slug that another conference's rename released can be taken")
      .givenEvents(
        conferenceCreated(created),
        chairAppointed(ChairAppointed(devconf, ada)),
        conferenceCreated(ConferenceCreated(otherconf, slug("kotlinconf"), "KotlinConf")),
        conferenceRenamed(ConferenceRenamed(otherconf, slug("kotlinconf"), slug("kotlinconf-2")))
      )
      .when(RenameConference(devconf, slug("kotlinconf")), byAda)
      .thenAccepted(List(conferenceRenamed(ConferenceRenamed(devconf, slug("devconf"), slug("kotlinconf"))))),
    scenario(renameConference, "Renaming a conference to the slug it holds claims it again, which changes nothing")
      .givenEvents(conferenceCreated(created), chairAppointed(ChairAppointed(devconf, ada)))
      .when(RenameConference(devconf, slug("devconf")), byAda)
      .thenAccepted(List(conferenceRenamed(ConferenceRenamed(devconf, slug("devconf"), slug("devconf"))))),
    scenario(renameConference, "Only the chair renames a conference")
      .givenEvents(conferenceCreated(created), chairAppointed(ChairAppointed(devconf, ada)))
      .when(RenameConference(devconf, slug("kotlinconf")), byGrace)
      .thenRejected(Chairing.NotChair),
    scenario(handOverChair, "The chair hands the conference over to another user")
      .givenEvents(conferenceCreated(created), chairAppointed(ChairAppointed(devconf, ada)))
      .when(HandOverChair(devconf, grace), byAda)
      .thenAccepted(List(chairHandedOver(ChairHandedOver(devconf, ada, grace)))),
    scenario(handOverChair, "After a handover the new chair chairs alone, and the former chair no longer does")
      .givenEvents(
        conferenceCreated(created),
        chairAppointed(ChairAppointed(devconf, ada)),
        chairHandedOver(ChairHandedOver(devconf, ada, grace))
      )
      .when(HandOverChair(devconf, carol), byAda)
      .thenRejected(Chairing.NotChair),
    scenario(handOverChair, "The new chair hands the conference over in turn")
      .givenEvents(
        conferenceCreated(created),
        chairAppointed(ChairAppointed(devconf, ada)),
        chairHandedOver(ChairHandedOver(devconf, ada, grace))
      )
      .when(HandOverChair(devconf, carol), byGrace)
      .thenAccepted(List(chairHandedOver(ChairHandedOver(devconf, grace, carol)))),
    scenario(handOverChair, "A conference that history gave two chairs rejects the next claim of its chair")
      .givenEvents(
        conferenceCreated(created),
        chairAppointed(ChairAppointed(devconf, ada)),
        chairAppointed(ChairAppointed(devconf, grace))
      )
      .when(HandOverChair(devconf, carol), byAda)
      .thenRejected(Chair)(devconf, grace),
    scenario(handOverChair, "A conference that doesn't exist isn't found")
      .when(HandOverChair(devconf, grace), byAda)
      .thenRejected(Chairing.ConferenceNotFound)
  )
