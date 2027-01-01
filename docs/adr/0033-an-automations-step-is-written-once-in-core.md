# An automation's step is written once, in core, and both runners run it

Amends ADR 0031, under which a scenario puts an automation back at the head with one swap: a scenario no longer touches an automation's checkpoint, so that swap, `reregister`, is gone. Amended by ADR 0049: a command never ends in a conflict, so an automation drops rejections only, and no conflict is left to encode. Amended by ADR 0065: an unanswered port and an undropped rejection no longer stop a runner, which sets the event aside, and `settle` answers with them instead of raising them. The drop-or-stop rule is a drop-or-fail rule. Amended by ADR 0068: a job's attempt at a row is the same step, `Reaction.reaches` says what it can lead to as well, and `Unreactable` names the automation or the job. Amended by ADR 0069: an unanswered port fails nothing if it asked to be left alone, and the runner pauses.

What one step of an automation does with one event that triggers it is written once, as `Reaction.step` in `core`, and the Pure runner and the store both run it. Before, it was written twice, in `Pure.reaction` and in the store's `handle`, and two more places mapped results back by hand: the Store runner turned the store's `Step` and exceptions back into a scenario's outcome through a captured request and a sentinel exception, and `Resolve.expected` listed the outcomes an automation can reach. The copies had drifted. The Pure runner let what a declared function threw escape raw, though it says it never throws, while the store wrapped it, and only the store could drop a conflict.

The step is a function over any `F` with `MonadThrow`, the shape `Interpreter.execute` already has. It takes the automation, the event, and three dependencies:
- `read`: the events any of the given query items select, up to one head the runner fixes.
- `answer`: the port's response to a request. Anything it raises means the port didn't answer.
- `execute`: the command's outcome for an input and metadata. The runner supplies the command's values inside it, pinned by a scenario or derived from the event's id, and decides it over a list or appends it with retries.

It returns a **reaction**, a value of one enum in `core`, and every case after the port was called holds the request:
- `Idle`: nothing triggers the automation.
- `Skipped`: it built no request, or no input.
- `Called`: it called its port and issues no command.
- `Unanswered`: the port didn't answer, with what `answer` raised.
- `Issued`: the command was accepted, with what the runner's `execute` accepted it with.
- `Dropped` and `Undropped`: the command ended in a rejection or a conflict, which the automation drops, or doesn't.

The step itself owns the order of the work, the trigger check, every skip, the drop-or-stop rule for rejections and conflicts alike, and carrying the request. Beside it, `Reaction.reaches` says which reactions an automation can lead to, the rule `Resolve.expected` wrote out by hand, and a law ties the two: every reaction the step returns is one `reaches` accepts.

What a declared function throws, whether a request, an input, the metadata or the decision model's fold, is a defect, not a reaction, so the step raises it as `Unreactable(automation, position)`, which moves from the store's `Defect` to `core`. What `read` and `execute` raise passes through untouched, because that is the runner's own failure, such as a store that can't be reached. Today's store wrapped a failed read of the decision model as `Unreactable` as well.

We considered three shapes, each designed to a different constraint:
- **A step written as data.** A coroutine that yields its needs (`Reading`, `Asking`, `Supplying`, `Executing`) and ends in a reaction, with no effect type at all, which each runner interprets. It is the most declarative of the three, but it makes the order of five needs part of the interface every runner must honour. The store would also have to drive it through a loop it writes itself.
- **One function with a record of dependencies and a port answered with an `Option`.** This leaves a handler's failure a store exception and an unanswered request a value, so the same event reads as two different things in the two runners.
- **One function whose port answer raises and whose reaction replaces the store's `Step`.** This is the one we chose, together with the first shape's idea of keeping the reachable reactions beside the step rather than in `Resolve`.

## Consequences

- **Unanswered as a value.** A port that raises is `Unanswered` in both runners, with the cause, which a store's runner records as the failure's class. A port table's miss is any raise, so the Store runner needs neither a captured request nor a sentinel exception.
- **Idle.** It means nothing triggers the automation. The step returns it for an event that doesn't carry the bare tags the automation is narrowed by, and the store's step for a checkpoint after which no event triggers it.
- **The store's `Step` is gone.** `store.step` returns the reaction, its request typed by the port the automation calls, and the envelopes the command appended. It returns a rejection it doesn't drop and a port that didn't answer as values, keeping the checkpoint, so a test reads them instead of a failed effect. The runners and `settle` still raise them, as `Defect.Undropped` and `Unanswered`, because that is what stops a runner and is recorded where every node sees it (ADR 0004, ADR 0009).
- **The Store runner and `react`.** The Store runner no longer moves a checkpoint. `react(automation, trigger, handlers, supplied)` appends the scenario's trigger and runs the step on it, with the supplied values pinned. `reregister` is gone. Which event a step takes after its checkpoint is tested through `store.step` alone.
- **Unreactable.** A scenario whose automation throws gives `Result.Unreactable` in both runners, a result rather than an outcome, because a scenario can't expect a throw. The Pure runner now never throws for what an automation declares. What the command it issues throws is not the automation's defect: it passes through `execute` unwrapped and escapes both runners as it does in a command scenario.
- **One encoding.** Both scenario runners encode a reaction into a scenario's outcome the same way, its request through the port's request schema. A conflict encodes like a rejection, under the name `Conflict`. It can't happen in a scenario, because its runner is the store's only writer.
- **Tests.** The step is tested in `core`, on the JVM and on JS, with recording dependencies: the order of the work, each skip, the request carried, unanswered, dropped and undropped (conflicts included), unreactable at the event's position for each declared function and the fold, a failing read passed through, and the law. The reaction scenarios of both runners keep passing unchanged.
