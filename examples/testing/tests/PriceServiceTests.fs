module PriceWatch.Tests.PriceServiceTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff
open PriceWatch.PriceService
open PriceWatch.Tests.Fakes

// ── Mocking the environment ─────────────────────────────────────

[<Fact>]
let ``a price comes from the provider in the environment`` () =
    task {
        // The environment is a plain interface: the test builds it from fakes.
        let provider = ScriptedProvider [ Price 101.5m ]
        let log = MemoryLog()

        let! result = getPrice "ACME" |> Effect.run (envWith provider log)

        Assert.Equal(Ok 101.5m, result)
        Assert.Equal<string list>([ "ACME = 101.5" ], log.Messages)
    }

// ── Retries with backoff, on a TestClock ────────────────────────

[<Fact>]
let ``a transient failure is retried after 100 ms, then 200 ms`` () =
    task {
        let clock = TestClock()
        let start = clock.Now
        let provider = ScriptedProvider [ Fail(ProviderUnavailable "503"); Fail(ProviderUnavailable "503"); Price 42m ]

        let result = getPrice "ACME" |> runOn clock (envWith provider (MemoryLog()))

        // Each backoff is a sleep on the clock: step through them. No real time passes.
        // Two sleeps are pending each time: the backoff and the 2-second deadline.
        do! advanceWhenSleeping clock 2 (ms 100.0)
        do! advanceWhenSleeping clock 2 (ms 200.0)

        let! result = result
        Assert.Equal(Ok 42m, result)
        Assert.Equal<DateTimeOffset list>([ start; start + ms 100.0; start + ms 300.0 ], provider.Calls)
    }

[<Fact>]
let ``it gives up after 3 retries with the last error`` () =
    task {
        let clock = TestClock()
        let provider = ScriptedProvider [ Fail(ProviderUnavailable "down") ]

        let result = getPrice "ACME" |> runOn clock (envWith provider (MemoryLog()))

        for delay in [ 100.0; 200.0; 400.0 ] do
            do! advanceWhenSleeping clock 2 (ms delay) // the backoff and the deadline

        let! result = result
        Assert.Equal(Error(ProviderUnavailable "down"), result)
        Assert.Equal(4, provider.CallCount) // the first call and 3 retries
    }

[<Fact>]
let ``a permanent error is not retried`` () =
    task {
        let clock = TestClock()
        let provider = ScriptedProvider [ Fail(UnknownSymbol "XYZ") ]

        // Nothing sleeps, so the effect ends without moving the clock.
        let! result = getPrice "XYZ" |> runOn clock (envWith provider (MemoryLog()))

        Assert.Equal(Error(UnknownSymbol "XYZ"), result)
        Assert.Equal(1, provider.CallCount)
    }

// ── Timeouts ────────────────────────────────────────────────────

[<Fact>]
let ``a provider that never answers times out after 2 seconds`` () =
    task {
        let clock = TestClock()
        let provider = ScriptedProvider [ Hang ]

        let result = getPrice "ACME" |> runOn clock (envWith provider (MemoryLog()))

        // Two sleepers: the hanging provider and the timeout's deadline.
        let! _ = clock.WaitForSleepers 2
        clock.Advance(TimeSpan.FromSeconds 2.0)

        let! result = result
        Assert.Equal(Error(TimedOut "ACME"), result)
        // The timeout cancelled the provider's wait: nothing is left sleeping.
        Assert.Equal(0, clock.PendingSleepCount)
    }

[<Fact>]
let ``retries count against the deadline`` () =
    task {
        let clock = TestClock()
        // Fails, then hangs on the retry: the 2 seconds run across both attempts.
        let provider = ScriptedProvider [ Fail(ProviderUnavailable "503"); Hang ]

        let result = getPrice "ACME" |> runOn clock (envWith provider (MemoryLog()))

        let! _ = clock.WaitForSleepers 2 // the backoff and the deadline
        clock.Advance(ms 100.0)
        let! _ = clock.WaitForSleepers 2 // the hanging retry and the deadline
        clock.Advance(ms 1900.0)

        let! result = result
        Assert.Equal(Error(TimedOut "ACME"), result)
    }

// ── Time-based state: the cache's TTL ───────────────────────────

[<Fact>]
let ``a cached price is reused for a minute, then fetched again`` () =
    task {
        let clock = TestClock()
        let provider = ScriptedProvider [ Price 10m; Price 11m ]
        let env = envWith provider (MemoryLog())

        let! first = getPrice "ACME" |> runOn clock env

        // Advance moves the time even when nothing sleeps: Clock.now reads it.
        clock.Advance(TimeSpan.FromSeconds 59.0)
        let! cached = getPrice "ACME" |> runOn clock env

        clock.Advance(TimeSpan.FromSeconds 1.0)
        let! refreshed = getPrice "ACME" |> runOn clock env

        Assert.Equal(Ok 10m, first)
        Assert.Equal(Ok 10m, cached)
        Assert.Equal(Ok 11m, refreshed)
        Assert.Equal(2, provider.CallCount)
    }

// ── Polling with a schedule ─────────────────────────────────────

[<Fact>]
let ``polling reads the price once a minute`` () =
    task {
        let clock = TestClock()
        let start = clock.Now
        let provider = ScriptedProvider [ Price 1m; Price 2m; Price 3m; Price 4m ]
        let log = MemoryLog()

        // The first read, then 3 more, a minute apart: 3 minutes of polling, run in milliseconds.
        let result = poll "ACME" (TimeSpan.FromMinutes 1.0) 3 |> runOn clock (envWith provider log)

        for read in 1..3 do
            // Once a read is logged, its deadline is gone: the one sleep left is the interval.
            do! waitUntil (fun () -> log.Messages.Length = read)
            do! advanceWhenSleeping clock 1 (TimeSpan.FromMinutes 1.0)

        let! result = result
        Assert.Equal(Ok 4m, result)
        Assert.Equal<DateTimeOffset list>([ for i in 0..3 -> start + TimeSpan.FromMinutes(float i) ], provider.Calls)
    }

// ── Typed errors, defects and cancellation ──────────────────────

[<Fact>]
let ``a bug in the provider is a defect: the task faults and nothing is retried`` () =
    task {
        let provider = ScriptedProvider [ Throw(InvalidOperationException "bug") ]

        // A defect isn't an Error in the Result: it's the exception, out of Effect.run.
        let! ex =
            Assert.ThrowsAsync<InvalidOperationException>(fun () ->
                getPrice "ACME" |> Effect.run (envWith provider (MemoryLog())) :> Task)

        Assert.Equal("bug", ex.Message)
        Assert.Equal(1, provider.CallCount) // retry is only for typed errors
    }

[<Fact>]
let ``cancelling during a backoff stops the retries`` () =
    task {
        let clock = TestClock()
        let provider = ScriptedProvider [ Fail(ProviderUnavailable "503") ]
        use cts = new CancellationTokenSource()

        let result =
            getPrice "ACME"
            |> Clock.withClock clock
            |> Effect.runWithCancellation (envWith provider (MemoryLog())) cts.Token

        // Cancel while it waits 100 ms before the first retry.
        let! _ = clock.WaitForSleepers 2 // the backoff and the deadline
        cts.Cancel()

        // Cancellation is neither a value nor an Error: it's an OperationCanceledException.
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> result :> Task)
        Assert.Equal(1, provider.CallCount)
        Assert.Equal(0, clock.PendingSleepCount)
    }

// ── Forked fibers ───────────────────────────────────────────────

[<Fact>]
let ``an interrupted watcher stops polling`` () =
    task {
        let clock = TestClock()
        let provider = ScriptedProvider [ Price 1m; Price 2m; Price 3m ]
        let log = MemoryLog()
        let env = envWith provider log

        // Start the watcher in the background; it would poll forever.
        let! started = EffectConcurrency.forkEffect (watch "ACME" (TimeSpan.FromMinutes 1.0)) |> runOn clock env
        let fiber = Result.defaultWith (fun _ -> failwith "fork failed") started

        do! waitUntil (fun () -> log.Messages.Length = 1)
        do! advanceWhenSleeping clock 1 (TimeSpan.FromMinutes 1.0)
        do! waitUntil (fun () -> log.Messages.Length = 2)
        let! _ = clock.WaitForSleepers 1 // the watcher waits for its next read
        Assert.Equal(2, provider.CallCount)

        // Interrupt waits for the fiber to stop; await then reports the interruption as None.
        let! _ = Fiber.interrupt fiber |> runOn clock env
        let! outcome = Fiber.await fiber |> runOn clock env
        Assert.Equal(Ok None, outcome)

        // Time passes, but nothing polls any more.
        clock.Advance(TimeSpan.FromMinutes 10.0)
        Assert.Equal(2, provider.CallCount)
        Assert.Equal(0, clock.PendingSleepCount)
    }
