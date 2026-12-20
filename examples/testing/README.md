# Testing code written with Effect

A small price service (`src/PriceService.fs`) and its tests (`tests/`). The service:
- fetches quotes from a provider;
- retries transient failures with exponential backoff;
- gives up after a 2-second deadline;
- caches quotes for a minute;
- polls on a schedule.

The tests cover all of it, including minutes of backoff and polling, in about 200 ms.

```bash
dotnet test examples/testing/tests
```

## The patterns

**Fake the environment with an object expression.** The service needs an `IPriceEnv`, a plain interface, so a test builds one from fakes with no mocking library (`tests/Fakes.fs`). `ScriptedProvider` answers each call from a list (`Price`, `Fail`, `Throw`, `Hang`) and records when it was called.

**Run on a `TestClock`.** `Effect.sleep`, schedule delays, `timeout` and `Clock.now` all use the current clock. `Clock.withClock clock` makes that a `TestClock` for the effect and everything it forks, so the service code doesn't change for tests.

**Step through waits.** Start the effect without awaiting it, wait until it's sleeping (`clock.WaitForSleepers n`), then move time forward (`clock.Advance`):

```fsharp
let result = getPrice "ACME" |> runOn clock env
do! advanceWhenSleeping clock 2 (ms 100.0)   // the first backoff (the deadline is the other sleep)
do! advanceWhenSleeping clock 2 (ms 200.0)   // the second
let! result = result
```

Count every sleep that's pending: a `timeout` is a sleep too. Sleeps of `Timeout.InfiniteTimeSpan` aren't counted, so a fake that hangs sleeps for a long finite time instead.

**Move the clock for time-based state.** `clock.Advance` moves the time even when nothing sleeps, and `Clock.now` reads it. The cache test checks a 60-second TTL this way.

**Assert each of the three outcomes in its own way:**
- **Typed error:** an expected failure is `Error e` in the `Result`, as in `Assert.Equal(Error(UnknownSymbol "XYZ"), result)`.
- **Defect:** a bug (an exception) faults the task returned by `Effect.run`. Assert it with `Assert.ThrowsAsync<InvalidOperationException>`. `retry` doesn't retry defects.
- **Cancellation:** it's an `OperationCanceledException`. Run with `Effect.runWithCancellation`, cancel, and assert with `Assert.ThrowsAnyAsync<OperationCanceledException>`.

**Check fibers stop.** `Fiber.interrupt` waits until the fiber has stopped, and `Fiber.await` then gives `None`. Afterwards, `clock.PendingSleepCount = 0` and a call count that no longer grows when time moves show that nothing was left running.
