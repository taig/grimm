package io.taig.grimm.store

import io.circe.Decoder
import io.circe.Encoder
import io.taig.grimm.EventModel
import io.taig.grimm.EventType

/** Where the tags of an event type's events come from: each tag type it declares, by its name, with the path of every
  * field its tags are derived from. The path is empty for a tag of the event as a whole, such as a bare one that every
  * event carries.
  *
  * A store records it for each event type, since an event keeps the tags it was appended with, and refuses a
  * declaration that would tag its events differently from those it holds (ADR 0048). The order the tags are declared in
  * isn't part of it, nor is the event type's version, or whether a field holds one value, an optional one or several.
  */
opaque type Tagging = Map[String, Set[List[String]]]

object Tagging:
  /** The tagging of every event type of `model`, by its name. */
  private[store] def of(model: EventModel[?, ?, ?, ?, ?, ?, ?, ?]): Map[String, Tagging] =
    model.events.types.map(eventType => (eventType.name: String) -> Tagging(eventType)).toMap

  /** The tagging that `eventType` declares. */
  private[grimm] def apply(eventType: EventType[?, ?, ?]): Tagging =
    eventType.selectors.groupMap(_.tagType: String)(_.path).map((tagType, paths) => tagType -> paths.toSet)

  /** Writes the paths in their order, as a set has none, so that two equal taggings are written alike. */
  given Encoder[Tagging] =
    Encoder[Map[String, List[List[String]]]].contramap:
      _.map((tagType, paths) => tagType -> paths.toList.sorted(using Ordering.Implicits.seqOrdering))

  given Decoder[Tagging] = Decoder[Map[String, Set[List[String]]]]

  extension (recorded: Tagging)
    /** What changed from this tagging to the one `declared` now, tag type by tag type in the order of their names. */
    def changes(declared: Tagging): List[Defect.Retagged.Change] =
      (recorded.keySet ++ declared.keySet).toList.sorted.flatMap: tagType =>
        (recorded.get(tagType), declared.get(tagType)) match
          case (None, _)              => Some(Defect.Retagged.Change.Gained(tagType))
          case (_, None)              => Some(Defect.Retagged.Change.Lost(tagType))
          case (Some(from), Some(to)) => Option.when(from != to)(Defect.Retagged.Change.Moved(tagType, from, to))
