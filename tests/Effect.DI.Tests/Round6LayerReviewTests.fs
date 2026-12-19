module Eff.Tests.Round6LayerReviewTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

/// A SynchronizationContext that counts the continuations posted to it, and runs them on the
/// thread pool so nothing hangs.
type private CountingContext() =
    inherit SynchronizationContext()
    member val Posts = 0 with get, set
    override this.Post(d, state) =
        this.Posts <- this.Posts + 1
        ThreadPool.QueueUserWorkItem(fun _ -> d.Invoke state) |> ignore
    override this.CreateCopy() = this :> SynchronizationContext

let private asyncEffect () : Effect<unit, string, int> =
    // Task.Run never posts to a context itself: any Post comes from the library's own awaits.
    Effect.fromTask (fun () -> Task.Run(fun () -> 1))

/// Starts f on a pool thread with context installed, so the library sees it as the caller's.
let private startUnder (context: SynchronizationContext) (f: unit -> Task<'T>) : Task<'T> =
    Task.Run<Task<'T>>(fun () ->
        let previous = SynchronizationContext.Current
        SynchronizationContext.SetSynchronizationContext context
        try
            f ()
        finally
            SynchronizationContext.SetSynchronizationContext previous)
        .Unwrap()

/// Baseline: Effect.run never posts to the caller's context.
[<Fact>]
let ``R6 baseline Effect.run posts nothing to the caller's SynchronizationContext`` () =
    task {
        let context = CountingContext()
        let! result = (startUnder context (fun () -> Effect.run () (asyncEffect ()))).WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok 1, result)
        Assert.Equal(0, context.Posts)
    }

/// Layer.build runs the layers' effects with the caller's SynchronizationContext, unlike
/// Effect.run: their continuations are posted back to it, so blocking on a build from a UI or
/// legacy ASP.NET thread deadlocks.
[<Fact>]
let ``R6 Layer.build posts nothing to the caller's SynchronizationContext`` () =
    task {
        let context = CountingContext()
        let layer = Layer.fromEffect (asyncEffect ())
        let! result = (startUnder context (fun () -> Layer.build layer)).WaitAsync(TimeSpan.FromSeconds 10.0)

        match result with
        | Ok(value, release) ->
            do! release ()
            Assert.Equal(1, value)
        | Error e -> failwith e

        Assert.Equal(0, context.Posts)
    }

/// Same for buildAndRun, which promises to run eff as Effect.run would.
[<Fact>]
let ``R6 Layer.buildAndRun posts nothing to the caller's SynchronizationContext`` () =
    task {
        let context = CountingContext()
        let layer = Layer.fromEffect (asyncEffect ())
        let program = Effect.env<int, string> |> Effect.map (fun n -> n + 1)
        let! result = (startUnder context (fun () -> Layer.buildAndRun layer program)).WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok 2, result)
        Assert.Equal(0, context.Posts)
    }
