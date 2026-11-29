package io.taig.grimm.sample

import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

/** Examples of finding a conference in the directory by its slug, and of listing it by title. */
object DirectoryScenarios:
  import ConferenceScenarios.{created, slug, thirdconf}
  import RegistrationScenarios.{byAda, devconf, otherconf}

  val listed: DirectoryEntry = DirectoryEntry(Some(slug("devconf")), "DevConf", published = false)

  val reads: List[Scenario.Read] = List(
    scenario(ConferenceDirectory, "A conference is found by its slug")
      .givenEvents(byAda)(
        conferenceCreated(created),
        conferenceCreated(ConferenceCreated(otherconf, slug("devconf-2"), "DevConf"))
      )
      .thenFound(ConferenceDirectory.bySlug)(slug("devconf"), Some(listed)),
    scenario(ConferenceDirectory, "A renamed conference is found by its new slug")
      .givenEvents(byAda)(
        conferenceCreated(created),
        conferenceRenamed(ConferenceRenamed(devconf, slug("devconf"), slug("devconf-2024"))),
        conferencePublished(ConferencePublished(devconf))
      )
      .thenFound(ConferenceDirectory.bySlug)(
        slug("devconf-2024"),
        Some(DirectoryEntry(Some(slug("devconf-2024")), "DevConf", published = true))
      ),
    scenario(ConferenceDirectory, "A slug that a rename gave up finds no conference")
      .givenEvents(byAda)(
        conferenceCreated(created),
        conferenceRenamed(ConferenceRenamed(devconf, slug("devconf"), slug("devconf-2024")))
      )
      .thenFound(ConferenceDirectory.bySlug)(slug("devconf"), None),
    scenario(ConferenceDirectory, "A slug that a rename gave up finds the conference that took it next")
      .givenEvents(byAda)(
        conferenceCreated(created),
        conferenceRenamed(ConferenceRenamed(devconf, slug("devconf"), slug("devconf-2024"))),
        conferenceCreated(ConferenceCreated(thirdconf, slug("devconf"), "DevConf Reloaded"))
      )
      .thenFound(ConferenceDirectory.bySlug)(
        slug("devconf"),
        Some(DirectoryEntry(Some(slug("devconf")), "DevConf Reloaded", published = false))
      ),
    scenario(ConferenceDirectory, "Published conferences are listed by title, page by page")
      .givenEvents(byAda)(
        conferenceCreated(ConferenceCreated(devconf, slug("devconf"), "DevConf")),
        conferenceCreated(ConferenceCreated(otherconf, slug("apiconf"), "APIConf")),
        conferenceCreated(ConferenceCreated(thirdconf, slug("zconf"), "ZConf")),
        conferencePublished(ConferencePublished(devconf)),
        conferencePublished(ConferencePublished(otherconf))
      )
      .thenFound(ConferenceDirectory.byTitle)(
        true,
        List(
          DirectoryEntry(Some(slug("apiconf")), "APIConf", published = true),
          DirectoryEntry(Some(slug("devconf")), "DevConf", published = true)
        )
      )
  )
