# Constraints check the final holders once, and can be released by holder

Supersedes the guard semantics and the `nextFree` read of ADR 0003. Its decision, that constraints guard the emitted claims after `decide`, stands.

Amended by ADR 0016: a value's holders are read in two rounds, so that a release by holder counts, and an `atMostOne` guard doesn't read a released holder's claims.

Completed by ADR 0017: an `atLeastOne` guard checks the values a release empties, finding a released holder's values through its claims, and a bare tag type's value is one global value.

For each value an append claims or releases, the guard starts from the holders it reads at the head. It applies the emitted events in order, and within one event, releases before claims. Then it checks the bound once, on the final set of holders. `atMostOne` fails if more than one holder remains. `atLeastOne` fails if a release left no holder. A release can name its value and holder, or only its holder: `.releasedBy(userErased)(holder = _.user)` releases every value that holder holds under the constraint. The guard finds those values through the holder's tag on the constraint's claim events. We chose one final check over checking after each event because it makes the order of events in an append irrelevant (a handover can revoke first or grant first), and a re-claim by the current holder is a no-op by construction. We added release by holder because an erasure event names only its subject. Before, erasure could release a value only if the erasure event also carried that value as a tag, which is why the sample needed an artificial `Administrator` tag on `UserErased`, and why it couldn't release an identity or a chair at all.

## Consequences

- The guard skips its own read of a value only if one of the decision model's query items covers it. That means the model's item has a superset of the constraint item's event types and a subset of its tags. Anything looser would let the guard rely on a read that selects fewer events.
- A releasing event only has to carry the holder's tag type. Release by holder reads the claims of that holder, so it adds that query item to the append condition.
- There is no built-in `nextFree`. An application derives the next free value with an ordinary projection over its own family tag, and the constraint still rejects a value that turns out to be taken. Its `holder` read stays, because create-or-find needs it.
- A constraint's value is matched as the printed tag value, so the application keeps printing injective. For example, a slug's base never ends in `-<digits>`, so `devconf-2` can only mean base `devconf`, ordinal 2.
