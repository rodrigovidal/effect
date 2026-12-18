module Eff.Tests.ReviewRegressionTests

open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type RE = Boom

let guard (body: unit -> Task<unit>) : Task =
    Task.Run<unit>(fun () -> body ()).WaitAsync(TimeSpan.FromSeconds 10.0)

/// zipPar: a defect in the first effect leaves the second running with a token nobody cancels.
[<Fact>]
let ``R1 zipPar cancels the second effect when the first dies`` () =
    guard (fun () ->
      task {
        let secondDone = TaskCompletionSource<string>()

        let first: Effect<unit, RE, int> =
            Effect(fun _ _ -> task {
                do! Task.Delay 20
                return failwith "defect in first" })

        let second: Effect<unit, RE, int> =
            Effect(fun _ ct -> task {
                try
                    do! Task.Delay(3000, ct)
                    secondDone.TrySetResult "ran to completion" |> ignore
                with :? OperationCanceledException ->
                    secondDone.TrySetResult "cancelled" |> ignore
                return Ok 2 })

        let! _ = Assert.ThrowsAsync<exn>(fun () -> EffectConcurrency.zipPar first second |> Effect.run () :> Task)
        // zipPar has returned: the second effect must be finished (cancelled) by now.
        Assert.True(secondDone.Task.IsCompleted, "second effect still running after zipPar returned")
      })

/// zipPar: a typed error in the second effect doesn't stop the first; zipPar waits it out.
[<Fact>]
let ``R2 zipPar fails fast when the second effect fails`` () =
    guard (fun () ->
      task {
        let first: Effect<unit, RE, int> = effect {
            do! Effect.sleep 3000
            return 1 }
        let second: Effect<unit, RE, int> = Effect.fail Boom
        let sw = Stopwatch.StartNew()
        let! r = EffectConcurrency.zipPar first second |> Effect.run ()
        Assert.Equal(Error Boom, r)
        Assert.True(sw.ElapsedMilliseconds < 1000, $"zipPar took {sw.ElapsedMilliseconds}ms")
      })

/// zipPar ran synchronous effects one after the other on the caller's thread. Each effect here
/// blocks until the other has started; run one after the other, the first would block in vain.
[<Fact>]
let ``R3 zipPar runs blocking effects in parallel`` () =
    guard (fun () ->
      task {
        use barrier = new Barrier(2)

        let blocking: Effect<unit, RE, int> =
            Effect(fun _ _ ->
                let met = barrier.SignalAndWait(TimeSpan.FromSeconds 8.0)
                Task.FromResult(Ok(if met then 1 else 0)))

        let! r = EffectConcurrency.zipPar blocking blocking |> Effect.run ()
        Assert.Equal(Ok(1, 1), r)
      })

/// supervised: a child defect aborts the wait loop, so later children are still running
/// after supervised returns, and the child's defect replaces the parent's own.
[<Fact>]
let ``R4 supervised waits for every child even when one died`` () =
    guard (fun () ->
      task {
        let secondDone = TaskCompletionSource<unit>()
        let child1: Effect<unit, RE, int> =
            Effect(fun _ _ -> task { do! Task.Delay 10
                                     return failwith "child1 defect" })
        let child2: Effect<unit, RE, int> =
            Effect(fun _ ct -> task {
                try do! Task.Delay(Timeout.Infinite, ct)
                with :? OperationCanceledException ->
                    // cleanup after cancellation
                    do! Task.Delay 300
                    secondDone.TrySetResult() |> ignore
                return Ok 2 })
        let parent: Effect<unit, RE, int> = effect {
            do! Effect.sleep 100
            return 42 }

        let! outcome =
            task {
                try
                    let! r = parent |> EffectConcurrency.supervised [ child1; child2 ] |> Effect.run ()
                    return Choice1Of2 r
                with ex -> return Choice2Of2 ex
            }
        Assert.True(secondDone.Task.IsCompleted, $"child2 still running after supervised returned ({outcome})")
      })

/// supervised: the parent's own defect is replaced by a child's defect.
[<Fact>]
let ``R5 supervised keeps the parent's defect`` () =
    guard (fun () ->
      task {
        let child: Effect<unit, RE, int> =
            Effect(fun _ _ -> task { do! Task.Delay 10
                                     return failwith "child defect" })
        let parent: Effect<unit, RE, int> =
            Effect(fun _ _ -> task { do! Task.Delay 100
                                     return failwith "parent defect" })
        let! ex = Assert.ThrowsAnyAsync<exn>(fun () -> parent |> EffectConcurrency.supervised [ child ] |> Effect.run () :> Task)
        Assert.Equal("parent defect", ex.Message)
      })

/// TestClock: a zero-length sleep never completes until someone advances the clock.
[<Fact>]
let ``R6 TestClock Sleep 0 completes immediately`` () =
    guard (fun () ->
      task {
        let clock = TestClock()
        let t = clock.Sleep(0) |> Effect.run ()
        let! finished = Task.WhenAny(t, Task.Delay 500)
        Assert.True((finished = (t :> Task)), "Sleep(0) did not complete without Advance")
      })

/// timeout with an invalid duration: Task.Delay throws after work has started, leaving it running.
[<Fact>]
let ``R7 timeout with invalid duration does not leak the work`` () =
    guard (fun () ->
      task {
        let started = TaskCompletionSource<unit>()
        let finished = TaskCompletionSource<string>()
        let work: Effect<unit, RE, int> =
            Effect(fun _ ct -> task {
                started.TrySetResult() |> ignore
                try
                    do! Task.Delay(2000, ct)
                    finished.TrySetResult "completed" |> ignore
                with :? OperationCanceledException -> finished.TrySetResult "cancelled" |> ignore
                return Ok 1 })
        let! _ = Assert.ThrowsAnyAsync<exn>(fun () ->
                    work |> EffectConcurrency.timeout (TimeSpan.FromMilliseconds -5.0) |> Effect.run () :> Task)
        do! Task.Delay 50
        Assert.True(not started.Task.IsCompleted || finished.Task.IsCompleted, "work still running after timeout threw")
      })

[<Fact>]
let ``R8 mergeAll of many streams`` () =
    guard (fun () ->
      task {
        let streams = List.init 5000 (fun i -> Stream.succeed i : Stream<unit, RE, int>)
        let! r = Stream.mergeAll streams |> Stream.runCount |> Effect.run ()
        Assert.Equal(Ok 5000, r)
      })
