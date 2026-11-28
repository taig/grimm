# An at-least-one guard checks the values a release empties

Completes ADR 0013's `atLeastOne` and the part of ADR 0016 it left to #62: finding a holder's values through its claims. The guard semantics of ADR 0013 and the dependent read of ADR 0016 stand.

An `atLeastOne` constraint is declared exactly like an `atMostOne` one. Its guard checks the values an append releases, where an `atMostOne` guard checks the values it claims. A release that names its value checks that value. A release by holder names only the holder, so the guard first reads the holder's claims, through the holder's tag on the constraint's claim events, and checks every value they name, each with its holders read as ADR 0016 describes. That is a read in three rounds at the same head, and the holder's claims join the append condition. The guard fails if the final holders are empty although the value had a holder at the head or during the append, which is exactly when a release left it with none. Its rejection carries the value and the last holder released from it. A release of a holder who doesn't hold the value changes nothing, so erasing a user who isn't an administrator releases nothing and isn't refused.

A bare tag type can be a constraint's value, which gives one global value, such as `Administrator` for the last administrator. A claim names only its holder, `.claimedBy(administratorGranted)(holder = _.user)`, and claims the value if the event carries the bare tag. It is released by holder. Its value is `Unit`, so its rejection's data is the holder alone.

We chose to read a released holder's values through its claims over carrying the value on every releasing event, for the reason ADR 0013 gives: an erasure event names only its subject.

## Consequences

- A constraint's type lists the event types that can break its bound: an `atMostOne` constraint's claims and an `atLeastOne` constraint's releases. Those are the commands it guards and whose result type its rejection joins. A claim never breaks an `atLeastOne` bound, and a release never breaks an `atMostOne` bound.
- A value nobody ever held isn't refused when a release names it, and neither is a value only former holders claimed.
- An erasure, or any release by holder, conflicts with a concurrent claim or release of any value its holder holds under an `atLeastOne` constraint, and with a concurrent claim by that holder.
