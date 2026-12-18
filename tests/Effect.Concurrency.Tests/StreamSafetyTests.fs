module Eff.Tests.StreamSafetyTests

open System
open System.Diagnostics
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type SErr = SFailed of string

/// Fails the test instead of hanging when the task doesn't finish in time.
let private within (ms: int) (t: Task<'T>) : Task<'T> =
    task {
        let! winner = Task.WhenAny(t :> Task, Task.Delay ms)

        if winner <> (t :> Task) then
            failwithf "did not finish within %dms" ms

        return! t
    }

// A. fromList must be linear in the size of the list
[<Fact>]
let ``fromList over a large list completes in linear time`` () =
    task {
        let sw = Stopwatch.StartNew()
        let! result = Stream.fromList (List.init 200_000 id) |> Stream.runCount |> Effect.run ()
        sw.Stop()

        Assert.Equal((Ok 200_000: Result<int, SErr>), result)
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds 5.0, $"fromList took {sw.Elapsed}")
    }

// B. take 0 must not run the stream
[<Fact>]
let ``take 0 of an infinite stream completes with no items`` () =
    task {
        let infinite: Stream<unit, SErr, int> = Stream.repeatEffect (Effect.succeed 1)
        // Task.Run: a synchronous infinite stream would otherwise block this thread forever.
        let! result = Task.Run<Result<int list, SErr>>(fun () -> infinite |> Stream.take 0 |> Stream.runCollect |> Effect.run ()) |> within 2000
        Assert.Equal(Ok [], result)
    }

// C. merge must not leave the other stream running after it returns
[<Fact>]
let ``merge stops the other stream when one stream hits a defect`` () =
    task {
        let emittedAfterReturn = ref 0
        let mutable returned = false

        let ticking: Stream<unit, SErr, int> =
            Stream.repeatEffect (
                Effect(fun () ct ->
                    task {
                        do! Task.Delay(10, ct)
                        if Volatile.Read(&returned) then Interlocked.Increment(&emittedAfterReturn.contents) |> ignore
                        return Ok 1
                    }))

        let exploding: Stream<unit, SErr, int> =
            Stream.fromEffect (Effect(fun () _ -> task {
                do! Task.Delay 30
                return failwith "defect in stream"
            }))

        let! ex =
            Assert.ThrowsAsync<exn>(fun () ->
                Stream.merge ticking exploding |> Stream.runDrain |> Effect.run () |> within 2000 :> Task)

        Volatile.Write(&returned, true)
        do! Task.Delay 100

        Assert.Equal("defect in stream", ex.Message)
        Assert.Equal(0, emittedAfterReturn.Value)
    }

// D. cancelling the parent must propagate, not end with a partial Ok
[<Fact>]
let ``cancelling the parent of repeatEffect propagates cancellation instead of a partial Ok`` () =
    task {
        use cts = new CancellationTokenSource()

        // The effect ignores the token, like plain synchronous code.
        let ticks: Stream<unit, SErr, int> =
            Stream.repeatEffect (Effect(fun () _ -> task {
                Thread.Sleep 5
                return Ok 1
            }))

        let running = Task.Run<Result<int list, SErr>>(fun () -> ticks |> Stream.runCollect |> Effect.runWithCancellation () cts.Token)
        do! Task.Delay 50
        cts.Cancel()

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> running |> within 2000 :> Task)
        ()
    }

[<Fact>]
let ``cancelling the parent of fromQueue propagates cancellation instead of a partial Ok`` () =
    task {
        use cts = new CancellationTokenSource()
        let! made = Queue.unbounded<unit, SErr, int> () |> Effect.run ()
        let q = match made with Ok q -> q | Error e -> failwithf "%A" e
        let! _ = Queue.offer 1 q |> Effect.run ()

        let running = Stream.fromQueue q |> Stream.runCollect |> Effect.runWithCancellation () cts.Token
        do! Task.Delay 50
        cts.Cancel()

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> running |> within 2000 :> Task)
        ()
    }

// E. fromQueue must not swallow an exception thrown downstream
[<Fact>]
let ``fromQueue does not swallow a cancellation exception thrown by the consumer`` () =
    task {
        let! made = Queue.unbounded<unit, SErr, int> () |> Effect.run ()
        let q = match made with Ok q -> q | Error e -> failwithf "%A" e
        let! _ = Queue.offer 1 q |> Effect.run ()
        let! _ = Queue.offer 2 q |> Effect.run ()

        // e.g. an HttpClient timeout: a TaskCanceledException that is not our cancellation
        let timingOut (x: int) : Effect<unit, SErr, int> =
            Effect(fun () _ -> task { return raise (TaskCanceledException "request timed out") })

        let! ex =
            Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
                Stream.fromQueue q |> Stream.mapEffect timingOut |> Stream.runDrain |> Effect.run () |> within 2000 :> Task)

        Assert.Equal("request timed out", ex.Message)
    }

// F. an infinite synchronous stream hands control back to its caller and can be cancelled
[<Fact>]
let ``an infinite synchronous stream returns to its caller and can be cancelled`` () =
    task {
        use cts = new CancellationTokenSource()
        let infinite: Stream<unit, SErr, int> = Stream.repeatEffect (Effect.succeed 1)

        // Called directly on this thread, no Task.Run: run must hand back a Task.
        let running = infinite |> Stream.runDrain |> Effect.runWithCancellation () cts.Token
        cts.Cancel()

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> running |> within 2000 :> Task)
        ()
    }

[<Fact>]
let ``take stops the upstream without running extra effects`` () =
    task {
        let runs = ref 0

        let counted: Stream<unit, SErr, int> =
            Stream.repeatEffect (Effect(fun () _ -> Task.FromResult(Ok(Interlocked.Increment(&runs.contents)))))

        let! result = counted |> Stream.take 3 |> Stream.runCollect |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3 ], result)
        Assert.Equal(3, runs.Value)
    }

[<Fact>]
let ``take on fromQueue ends once enough items arrived`` () =
    task {
        let! made = Queue.unbounded<unit, SErr, int> () |> Effect.run ()
        let q = match made with Ok q -> q | Error e -> failwithf "%A" e

        for i in 1..5 do
            let! _ = Queue.offer i q |> Effect.run ()
            ()

        let! result = Stream.fromQueue q |> Stream.take 2 |> Stream.runCollect |> Effect.run () |> within 2000

        Assert.Equal(Ok [ 1; 2 ], result)
        // The rest stays in the queue.
        let! left = Queue.size q |> Effect.run ()
        Assert.Equal((Ok 3: Result<int, SErr>), left)
    }
