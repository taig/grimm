# A port can ask to be left alone

Amends ADR 0009: signals report that a runner pauses and that its port answered again, the status shows until when it
pauses, and settling answers that it met a pause. Amends ADR 0029: an automation that is switched off keeps its pause.
Amends ADR 0031: a registration holds its runner's pause as well, and a swap compares all of a registration, not its
checkpoint alone. Amends ADR 0033: an unanswered port is no failure of the event if it asked to be left alone. Amends
ADR 0065: an entry without a failure is also one whose event was met with that answer, and a pause takes nothing of the
time for which an automation tries an event. Amended by ADR 0070: the entry of an event that is refused is written once
more, as it says that an attempt at it runs. Amended by ADR 0075: a pause says since when the port has asked to be left
alone, which an answer to a call from before the pause starts over. An entry holds a time on the wall and how long its
runner had paused by then, in place of a time of the clock that stands still.

A provider has limits. Once one is reached, it refuses every request for a while, and often says for how long. To an
automation, each refusal was a failure like any other (ADR 0065). So every event ran into the limit by itself, was set
aside with a pause of its own, and asked a provider again after seconds that had just asked for ten minutes.

Now a port's handler can say **"not now"**: it raises `Port.NotNow(until)`, with the time to come back or without one
(#173, part of #170). Then the whole automation **pauses**. It starts nothing before that time, neither a new event nor
one that is set aside, and no event counts a failure for it.

**It is an error, not a response.** What a port answers with is part of the domain, and an automation decides on it. That
a provider is busy is nothing to decide on: what has to happen is the same, only later. So no port has to declare it, and
any handler can raise it. It is no reaction of its own either. The port didn't answer, and only the runner needs to know
why, so it stays `Reaction.Unanswered`, and the runner looks at the cause.

**A port table doesn't say it.** A scenario says what an automation does about an event. If a port doesn't answer, that
is nothing, whatever the reason, and a table says so by not answering a request. An entry for "not now" would lead to the
same reaction, and a scenario would seem to test a pause that only a store has.

**Without a time, the pause lasts a minute,** then two, four and so on up to half an hour, doubling each time the port
still says "not now" after a pause. An answer starts that over. A time that is over already is as good as none, as
waiting for it would mean to ask again at once. Every pause in a row counts, also one whose time the provider named. The
lengths aren't a setting. They only matter for a provider that names no time, and a handler that knows better names one.

**Calls that ran at once count as one refusal.** With a concurrency of ten, a limit is met ten times. The first refusal
begins the pause, and the others find it: they can only move its end to a later time that they name, and never make the
next pause longer. What tells them apart is the pause there was when their events were started. For the same reason, an
answer to a call that was made before the pause doesn't end it. An event that was started before the pause, but didn't
get to its call yet, doesn't make it anymore.

**The pause is stored with the runner's registration:** until when it lasts, and how many refusals in a row led to it. So
a restart doesn't shorten it, a deploy takes it over, and every node's status shows it. It stays there once it is over,
until the port answers, as the next refusal has to know how long the last pause was. Nothing about it is an automation's
own. Whatever calls a port for a runner can pause by it, and how long is decided in one place, `Registry`.

**A swap compares all of a registration.** It compared the checkpoint alone, so that the last of two writers won. That
was fine as long as the runner was the only one to write. Now a call that is refused writes as well, while the runner
moves the checkpoint for the next event, and either could undo what the other one wrote. So whoever finds that the
registration changed reads it again and decides anew.

**The event was taken, so its entry stays,** and the event is tried again once the pause is over. All that is written to
the entry is that no attempt at the event runs anymore (ADR 0070). An event that had failed before keeps its failures,
and its next pause goes on from there. An event whose first call was refused wasn't tried yet: its first attempt is the
one after the pause.

**A pause takes nothing of the time for which an automation tries an event** (ADR 0065). Otherwise a provider that asks
to be left alone for a day would have every event given up that had failed once before, at its first failure after that.
So that time is counted by a clock that stands still while the automation pauses. The registration holds how long its
runner paused in all, and an entry when its event was first tried by that clock, once it failed. That holds for every
event, whether it was refused itself, waited beside the refused one or was still being handled as the pause began. The
time does go on while nothing runs or the automation is switched off, as before: that is the application's doing, and no
answer of a provider.

**Settling ends at a pause** instead of waiting for it, and answers with it beside what failed, as `Settled.paused`. What
the automation had to do from then on stays undone. It doesn't go on even if the pause is over by the time it looks
again, so it always ends. The other automations go on. `store.step` does nothing while an automation pauses, and answers
`Idle`.

**What an operator sees.** The status is `Paused(until)`, unless the automation is switched off or backs off, which says
more about why nothing happens. `Signal.Runner.Paused` is reported when a pause begins and whenever its end moves, and
`Signal.Runner.Unpaused` when the port answered for the first time after one. That a pause is over by the clock is no
news: its end was reported when it began, and the port may say "not now" again a second later.

## Considered

- **Pause only the event that was refused.** Each of the others would find out by itself, and keep the provider busy with
  requests it asked not to get.
- **Count it as a failure of the event,** with a longer pause. An event would then be given up because its provider was
  busy.
- **Have the handler wait.** It would hold its place in the concurrency window, a deploy would cut it off, and nobody
  would see why nothing happens.
- **Pause per port.** Two automations that call the same port would share a limit that the provider may well count by the
  kind of request. Each of them finds out with one call.
- **Keep the pause in a table of its own.** It would be read beside the registration at every step, and would have to go
  when the registration does.
- **Let the time of an event go on during a pause,** as what nobody needs after a day isn't needed after a day of pauses
  either. But the event would be lost because its provider was busy, after fewer attempts than without the limit.
- **Move the first attempt of each event that is set aside as a pause begins.** That needs no second clock, but writes
  every entry of the automation at each pause, and misses those that are being handled just then.
- **Report the end of a pause when its time has come.** A runner would have to wake up for it, also if it has nothing to
  do, and a node that just started would report the end of a pause that another one began.

## Consequences

- **After a pause without a time, every free place in the concurrency window asks again at once.** If the port still says
  "not now", that is up to as many calls as the window holds. We considered sending a single one first, but then a slow
  call would hold up all the others after each pause, and a window is small.
- **Whether a pause is over is judged by the clock of the node that runs the runners,** as whether an event is due is (ADR
  0030).
- **If the store fails before a pause is written,** nobody knows of it. The runner backs off, and then asks the port once
  more.
- **An event may be given up later than its automation declares,** by as long as the automation paused since its first
  attempt. What must not happen after a certain time is for the automation to skip, by the time it finds in the event.
- **A time an entry is due at may be over while its automation pauses,** and the status shows it like that. The event is
  tried at that time or at the end of the pause, whichever comes later.
- **`store.react` knows no pause,** as it has no registration. "Not now" is an unanswered port there, like any other.
- **Migrating adds three columns** to the table of the checkpoints: until when a runner pauses, how often in a row its port
  asked for it, and how long it paused in all.
