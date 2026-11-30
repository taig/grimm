# The erasure runner finds the rows after the appends that held the key

Implements the erasure runner of ADR 0014 (#71). Amends ADR 0024, whose `grimm_checkpoint` was to hold every runner that isn't a read model.

For each erasure event, the erasure runner destroys the key of every subject the event erases. It then takes the store-wide lock once, as an append would, and reads the head while holding it (`Backend.committedHead`). It finds the affected rows among the events up to that head that are tagged with one of those subjects and that a read model handles, and rebuilds them with `Backend.rebuild`. We wait for the lock because an append reveals the values it folds into inline rows while it holds the lock, and it commits only afterwards. An append that revealed a subject's value just before the key was destroyed can still be in flight when the runner reads an ordinary head. Its row would then never be rebuilt, and it would keep the plaintext for good. Waiting for the lock costs every erasure one round trip on the lock, and erasures are rare. We chose this over a rebuild that also finds new rows under the lock, among the events after its own head. That would put a second search for rows into every backend's rebuild, and the search would run while every append waits.

## Consequences

- An async catch-up that revealed a batch before the key was destroyed never writes a stale row over a rebuilt one. Its events were committed before the destroy, so the rebuild covers them, and the fold-once rule skips them.
- The erasure runner has a registry row of its own, `grimm_erasure`, which records the set of erasure event types it was registered for. Registering it for another set starts it over from the start. The repeated erasures are harmless, because destroying a key and rebuilding a row are both idempotent.
- The Pure runner shreds the personal values of every subject that an erasure event in a scenario's history erases. The Store runner lets the erasure runner pass the history before it decides, so both runners read the same values.
- Read model versions that are stored but no longer declared aren't rebuilt. They are reported at acquire, and they keep whatever they held until someone drops them.
