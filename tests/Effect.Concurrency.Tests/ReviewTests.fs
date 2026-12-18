module Eff.Tests.ReviewTests

open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type RErr = RFailed

/// D1: completing a Deferred must not run the waiter's code on the completer's thread
[<Fact>]
let ``Deferred.succeed returns without running the waiter's continuation inline`` () =
    // Task.Run: no SynchronizationContext, as in a console app or ASP.NET Core. xUnit's own
    // context would dispatch the continuation and hide the problem.
    Task.Run<unit>(fun () ->
      task {
        let! made = Deferred.make<unit, RErr, int> () |> Effect.run ()
        let d = match made with Ok d -> d | Error e -> failwithf "%A" e

        // The waiter does slow synchronous work right after its await.
        let waiter =
            task {
                let! _ = Deferred.await d |> Effect.run ()
                Thread.Sleep 500
            }

        do! Task.Delay 50
        let sw = Stopwatch.StartNew()
        let! _ = Deferred.succeed 1 d |> Effect.run ()
        sw.Stop()

        do! waiter
        Assert.True(sw.ElapsedMilliseconds < 250, $"succeed took {sw.ElapsedMilliseconds}ms: it ran the waiter inline")
      })

/// T1: a sleeper that sleeps again when woken must not break Advance
[<Fact>]
let ``TestClock.Advance survives a sleeper that sleeps again when woken`` () =
    task {
        let clock = TestClock()

        let sleeper: Effect<unit, RErr, unit> =
            effect {
                do! clock.Sleep 10
                do! clock.Sleep 10
            }

        let running = Effect.run () sleeper
        let! ready = clock.WaitForSleepers 1
        Assert.True ready

        clock.AdvanceByMillis 10
        let! again = clock.WaitForSleepers 1
        Assert.True again
        clock.AdvanceByMillis 10

        let! result = running
        Assert.Equal(Ok(), result)
    }

/// T2: a cancelled sleep must not stay counted as pending
[<Fact>]
let ``TestClock forgets a sleep once it is cancelled`` () =
    task {
        let clock = TestClock()
        use cts = new CancellationTokenSource()

        let running = clock.Sleep 1000 |> Effect.runWithCancellation () cts.Token
        let! ready = clock.WaitForSleepers 1
        Assert.True ready

        cts.Cancel()
        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> (running: Task<Result<unit, RErr>>) :> Task)

        Assert.Equal(0, clock.PendingSleepCount)
    }
