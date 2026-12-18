/// Regression tests for bugs found by the independent review of the new Stream operators.
module Eff.Tests.StreamReviewTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private guard (seconds: float) (body: unit -> Task<unit>) : Task =
    Task.Run<unit>(fun () -> body ()).WaitAsync(TimeSpan.FromSeconds seconds)

/// zip should end when the right side ends, even if the left never emits.
[<Fact>]
let ``R5-1 zip ends when right is empty and left never emits`` () =
    task {
        let! q = Queue.unbounded<unit, string, int> () |> Effect.run ()
        let q = match q with Ok q -> q | Error _ -> failwith "q"
        use cts = new CancellationTokenSource()
        let run =
            Stream.zip (Stream.fromQueue q) (Stream.empty: Stream<unit, string, int>)
            |> Stream.runCollect
            |> Effect.runWithCancellation () cts.Token
        let! result = run.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok [], result)
    }

[<Fact>]
let ``R5-1b zip reports the right side's error while left never emits`` () =
    task {
        let! q = Queue.unbounded<unit, string, int> () |> Effect.run ()
        let q = match q with Ok q -> q | Error _ -> failwith "q"
        use cts = new CancellationTokenSource()
        let run =
            Stream.zip (Stream.fromQueue q) (Stream.fail "boom": Stream<unit, string, int>)
            |> Stream.runCollect
            |> Effect.runWithCancellation () cts.Token
        let! result = run.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Error "boom", result)
    }

/// After item 1 fails, results of items 2 and 3 must not be emitted.
[<Fact>]
let ``R5-2 mapEffectPar emits no results after the failed item`` () =
    guard 10.0 (fun () ->
      task {
        let seen = Collections.Concurrent.ConcurrentQueue<int>()
        let mutable doneCount = 0
        let othersDone = TaskCompletionSource()
        let f x : Effect<unit, string, int> =
            Effect(fun _ _ -> task {
                if x = 1 then
                    do! othersDone.Task
                    return Error "item 1 failed"
                else
                    if Interlocked.Increment(&doneCount) = 2 then othersDone.TrySetResult() |> ignore
                    return Ok x })
        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.mapEffectPar 3 f
            |> Stream.runForEach (fun x -> seen.Enqueue x)
            |> Effect.run ()
        Assert.Equal(Error "item 1 failed", result)
        Assert.Equal<int list>([], List.ofSeq seen)
      })

/// catchAll must not run the handler into a consumer that already said stop.
[<Fact>]
let ``R5-3 catchAll after take does not emit past the stop`` () =
    guard 10.0 (fun () ->
      task {
        let! result =
            (Stream.fromList [ 1; 2; 3 ]: Stream<unit, string, int>)
            |> Stream.ensuring (Effect.fail "finalizer failed")
            |> Stream.catchAll (fun _ -> Stream.fromList [ 10; 20 ])
            |> Stream.take 1
            |> Stream.runCollect
            |> Effect.run ()
        Assert.Equal("Ok [1]", sprintf "%A" result)
      })

[<Fact>]
let ``R5-3b catchAll with runHead keeps the first item`` () =
    guard 10.0 (fun () ->
      task {
        let! result =
            (Stream.fromList [ 1; 2; 3 ]: Stream<unit, string, int>)
            |> Stream.ensuring (Effect.fail "finalizer failed")
            |> Stream.catchAll (fun _ -> Stream.fromList [ 10; 20 ])
            |> Stream.runHead
            |> Effect.run ()
        Assert.Equal("Ok (Some 1)", sprintf "%A" result)
      })

[<Fact>]
let ``R5-4 buffer and mapEffectPar end with OCE on cancellation`` () =
    guard 10.0 (fun () ->
      task {
        for build in [ (fun (s: Stream<unit, string, int>) -> Stream.buffer 4 s)
                       (fun s -> Stream.mapEffectPar 3 (fun x -> Effect.succeed x) s)
                       (fun s -> Stream.zip s s |> Stream.map fst) ] do
            use cts = new CancellationTokenSource()
            let started = TaskCompletionSource()
            let run =
                Stream.repeatEffect (Effect.succeed 1) |> build
                |> Stream.runForEach (fun _ -> started.TrySetResult() |> ignore)
                |> Effect.runWithCancellation () cts.Token
            do! started.Task
            cts.Cancel()
            let! ex = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> run :> Task)
            ignore ex
      })

[<Fact>]
let ``buffer does not hide a defect of its upstream after the consumer stopped`` () =
    guard 10.0 (fun () ->
      task {
        // The upstream dies while cleaning up after the consumer stopped.
        let dying: Stream<unit, string, int> =
            Stream.fromList [ 1; 2; 3 ] |> Stream.ensuring (Effect.fromTask (fun () -> failwith "cleanup died"))

        let! ex = Assert.ThrowsAnyAsync<Exception>(fun () -> dying |> Stream.buffer 1 |> Stream.take 1 |> Stream.runCollect |> Effect.run () :> Task)

        // It may come with the cancellation buffer asked of its upstream, as ensuring reports both.
        let messages =
            match ex with
            | :? AggregateException as agg -> agg.Flatten().InnerExceptions |> Seq.map (fun e -> e.Message) |> List.ofSeq
            | e -> [ e.Message ]

        Assert.Contains("cleanup died", messages)
      })
