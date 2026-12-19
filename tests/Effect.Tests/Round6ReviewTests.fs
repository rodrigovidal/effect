module Eff.Tests.Round6ReviewTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

/// Effect.run: "its own continuations run on the thread pool (as with ConfigureAwait(false)) and
/// never need the caller's thread". Run from a task on a custom TaskScheduler, the effect's own
/// continuations are scheduled back onto that scheduler instead.
[<Fact>]
let ``R6 Effect.run continuations do not run on the caller's TaskScheduler`` () =
    task {
        let pair = ConcurrentExclusiveSchedulerPair()

        let eff: Effect<unit, string, TaskScheduler> =
            effect {
                // Task.Run always completes on the default scheduler: only the effect's own
                // continuation decides where the rest runs.
                do! Effect.fromTask (fun () -> Task.Run(fun () -> 0)) |> Effect.ignore
                return TaskScheduler.Current
            }

        let started =
            Task.Factory
                .StartNew((fun () -> Effect.run () eff), CancellationToken.None, TaskCreationOptions.None, pair.ExclusiveScheduler)
                .Unwrap()

        let! result = started.WaitAsync(TimeSpan.FromSeconds 10.0)

        match result with
        | Ok scheduler -> Assert.Same(TaskScheduler.Default, scheduler)
        | Error e -> failwith e
    }

/// The consequence: blocking on Effect.run from a single-threaded scheduler deadlocks, which
/// Effect.run promises it does not ("never need the caller's thread").
[<Fact>]
let ``R6 blocking on Effect.run from an exclusive TaskScheduler does not deadlock`` () =
    task {
        let pair = ConcurrentExclusiveSchedulerPair()

        let eff: Effect<unit, string, int> =
            effect {
                do! Effect.fromTask (fun () -> Task.Run(fun () -> 0)) |> Effect.ignore
                return 42
            }

        let blocking =
            Task.Factory.StartNew(
                (fun () -> (Effect.run () eff).Wait(TimeSpan.FromSeconds 5.0)),
                CancellationToken.None,
                TaskCreationOptions.None,
                pair.ExclusiveScheduler
            )

        let! completed = blocking.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.True(completed, "Effect.run needed the blocked caller's TaskScheduler to finish")
    }
