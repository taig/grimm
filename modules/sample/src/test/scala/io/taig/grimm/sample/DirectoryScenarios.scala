package io.taig.grimm.sample

import io.taig.grimm.Circle
import io.taig.grimm.Point
import io.taig.grimm.scenario.Scenario
import io.taig.grimm.scenario.scenario

import java.util.UUID

/** Examples of finding a conference in the directory by its slug, of listing it by title, and of finding it near a
  * point.
  */
object DirectoryScenarios:
  import ConferenceScenarios.{created, slug, thirdconf}
  import RegistrationScenarios.{byAda, devconf, otherconf}

  val listed: DirectoryEntry = DirectoryEntry(Some(slug("devconf")), "DevConf", published = false)

  val fourthconf: ConferenceId = ConferenceId(UUID.fromString("00000000-0000-0000-0000-00000000c0f4"))

  val berlin: Point = Point(52.520008, 13.404954)
  val potsdam: Point = Point(52.390569, 13.064473)
  val hamburg: Point = Point(53.551086, 9.993682)
  val munich: Point = Point(48.135125, 11.581981)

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
      ),
    scenario(ConferenceDirectory, "Published conferences near a point are found nearest first, page by page")
      .givenEvents(byAda)(
        conferenceCreated(ConferenceCreated(devconf, slug("devconf"), "DevConf")),
        conferenceCreated(ConferenceCreated(otherconf, slug("apiconf"), "APIConf")),
        conferenceCreated(ConferenceCreated(thirdconf, slug("zconf"), "ZConf")),
        conferenceCreated(ConferenceCreated(fourthconf, slug("munichconf"), "MunichConf")),
        conferenceLocated(ConferenceLocated(devconf, potsdam)),
        conferenceLocated(ConferenceLocated(otherconf, berlin)),
        conferenceLocated(ConferenceLocated(thirdconf, hamburg)),
        conferenceLocated(ConferenceLocated(fourthconf, munich)),
        conferencePublished(ConferencePublished(devconf)),
        conferencePublished(ConferencePublished(otherconf)),
        conferencePublished(ConferencePublished(fourthconf))
      )
      .thenFound(ConferenceDirectory.near)(
        (true, Circle(berlin, meters = 300_000)),
        List(
          DirectoryEntry(Some(slug("apiconf")), "APIConf", published = true, Some(berlin)),
          DirectoryEntry(Some(slug("devconf")), "DevConf", published = true, Some(potsdam))
        )
      ),
    scenario(ConferenceDirectory, "A conference without a venue is found near no point")
      .givenEvents(byAda)(
        conferenceCreated(ConferenceCreated(devconf, slug("devconf"), "DevConf")),
        conferencePublished(ConferencePublished(devconf))
      )
      .thenFound(ConferenceDirectory.near)((true, Circle(berlin, meters = 30_000_000)), Nil)
  )
