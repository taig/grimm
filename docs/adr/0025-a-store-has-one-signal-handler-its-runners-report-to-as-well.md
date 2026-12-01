# A store has one signal handler, which its runners report to as well

Implements the signals of ADR 0009 (#69). Amends ADR 0009, which has the application supply a handler when wiring `Store(…)` and another when wiring `store.runners(…)`. Amended by ADR 0027, under which `store.status` reads whether an automation is switched off from the settings of the node it is asked on.

The application supplies one `Signal => F[Unit]` when it acquires a store, and everything the store reports goes to it: what acquiring reports, a command's retried conflict, and what its runners report (the runner lock taken or lost, a runner backing off or resuming). `store.runners` takes no handler of its own. We chose one handler over one per resource because the application routes every signal the same way, so a second parameter would only be passed the same function again, and because `store.runners` is about to take the ports that automations call (#73), where a handler beside them would be noise.

## Consequences

- The store wraps the handler once, so that anything it raises, even while it builds its effect, is ignored wherever it is called.
- A node that serves and runs sends both kinds of signals to one place. An application that wants runner signals apart matches on `Signal.Runner`.
- `store.status` is not a signal: it is read from the backend, so every node answers alike, and it shows how long a runner's oldest pending event has waited, which signals, reported on the node that runs it, can't.
