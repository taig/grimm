# Grimm reports through typed signals and never logs

Amended by ADR 0012: no otel4s spans or metrics in v0. Amended by ADR 0025: a store has one handler, which its runners report to as well. Amended by ADR 0029, under which `store.status` reads whether an automation is switched off from the settings of the node it is asked on. Amended by ADR 0036: a failed statement holds no values either. Amended by ADR 0065: signals report each event that an automation set aside, and the one that succeeded after that or was given up, and `store.status` shows what is set aside. Amended by ADR 0069: signals report that a runner pauses, as its port asked to be left alone, and that the port answered again, and `store.status` shows until when it pauses. Amended by ADR 0070: a signal reports each event whose process crashed while it was handled. Amended by ADR 0072: signals report the rows that a job fails at and gives up, and name each by its key, the one tag value that a signal carries.

Grimm has no logging dependency and writes no log lines. What happens while the store serves or runs (a runner stopping, an automation dropping an event, a conflict retried, a startup build's progress) is reported as a **signal**: a value of a sealed type in `store`, handed to a `Signal => F[Unit]` the application supplies when wiring `Store(…)` and `store.runners(…)`, with a no-op default. We chose this over logging through log4cats, which would tie Grimm to one logging library (the first application to be built on it uses another) and leave tests nothing to assert on but text, and over a `Stream[F, Signal]` behind a topic, which brings buffering, a policy for a full buffer, and a fiber the application must keep draining it.

## Consequences

- The handler is called inline where the signal happens. Anything it raises is ignored, and a slow handler slows only its own runner. An application that wants decoupling puts its own queue behind the handler.
- Tests assert on signals with a recording handler, and Tier 1 of the conformance suite does.
- Signals carry identifiers only, never event data, state, input or tag values, so a handler can't leak a personal value into a log.
- Spans and metrics are not signals: they go through otel4s, because a span has to wrap the work it measures.
