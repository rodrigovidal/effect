module Eff.Tests.StreamRound4Tests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private guard (seconds: float) (body: unit -> Task<unit>) : Task =
    Task.Run<unit>(fun () -> body ()).WaitAsync(TimeSpan.FromSeconds seconds)

let private after (gate: TaskCompletionSource) (x: 'A) : Effect<unit, string, 'A> =
    Effect.fromTask (fun () ->
        task {
            do! gate.Task
            return x
        })

let private messagesOf (ex: exn) =
    match ex with
    | :? AggregateException as agg -> agg.Flatten().InnerExceptions |> Seq.map (fun e -> e.Message) |> List.ofSeq
    | e -> [ e.Message ]

/// The consumer dies on item 1; item 2, in flight, then fails with a typed error.
/// The consumer's defect came first and must not be replaced by the later typed error.
[<Fact>]
let ``P1 mapEffectPar does not hide a defect of its consumer behind a later typed error`` () =
    guard 10.0 (fun () ->
      task {
        let consumerDied = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let f x : Effect<unit, string, int> =
            if x = 1 then Effect.succeed 1
            else Effect(fun _ _ -> task {
                do! consumerDied.Task
                return Error "late" })
        let run () =
            Stream.fromList [ 1; 2 ]
            |> Stream.mapEffectPar 2 f
            |> Stream.runForEach (fun _ ->
                consumerDied.TrySetResult() |> ignore
                failwith "consumer died")
            |> Effect.run ()
        let! ex = Assert.ThrowsAnyAsync<Exception>(fun () -> run () :> Task)
        Assert.Contains("consumer died", messagesOf ex)
      })

/// The upstream dies after emitting item 1; item 1 then fails with a typed error.
[<Fact>]
let ``P2 mapEffectPar does not hide a defect of its upstream behind a later typed error`` () =
    guard 10.0 (fun () ->
      task {
        let upstreamDied = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let upstream: Stream<unit, string, int> =
            Stream(fun _ _ emit -> task {
                let! _ = emit 1
                upstreamDied.TrySetResult() |> ignore
                return failwith "upstream died" })
        let f _ : Effect<unit, string, int> =
            Effect(fun _ _ -> task {
                do! upstreamDied.Task
                return Error "late" })
        let run () = upstream |> Stream.mapEffectPar 2 f |> Stream.runDrain |> Effect.run ()
        let! ex = Assert.ThrowsAnyAsync<Exception>(fun () -> run () :> Task)
        Assert.Contains("upstream died", messagesOf ex)
      })

/// take 1 got its item; the typed error of an item started ahead of time must not matter,
/// as with take on mapEffect and with buffer.
[<Fact>]
let ``P3 mapEffectPar then take ignores the typed error of an item in flight after the stop`` () =
    guard 10.0 (fun () ->
      task {
        let consumerGot = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let f x : Effect<unit, string, int> =
            if x = 1 then Effect.succeed 1
            else Effect(fun _ _ -> task {
                do! consumerGot.Task
                return Error "late" })
        let! result =
            Stream.fromList [ 1; 2 ]
            |> Stream.mapEffectPar 2 f
            |> Stream.tap (fun _ -> consumerGot.TrySetResult() |> ignore)
            |> Stream.take 1
            |> Stream.runCollect
            |> Effect.run ()
        // The sequential version is Ok [1].
        let! sequential =
            Stream.fromList [ 1; 2 ]
            |> Stream.mapEffect (fun x -> if x = 1 then Effect.succeed 1 else Effect.fail "late")
            |> Stream.take 1
            |> Stream.runCollect
            |> Effect.run ()
        Assert.Equal(Ok [ 1 ], sequential)
        Assert.Equal("Ok [1]", sprintf "%A" result)
      })

/// zip |> take 1: the left stream fails after its first item, but take already got its pair.
[<Fact>]
let ``P4 zip then take ignores a typed error that comes after the stop`` () =
    guard 10.0 (fun () ->
      task {
        let leftFailed = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let left: Stream<unit, string, int> =
            Stream.concat
                (Stream.fromList [ 1 ])
                (Stream.fromEffect (Effect(fun _ _ ->
                    leftFailed.TrySetResult() |> ignore
                    Task.FromResult(Error "late"))))
        let right: Stream<unit, string, int> = Stream.repeatEffect (Effect.succeed 1)
        let! result =
            Stream.zip left right
            |> Stream.mapEffect (after leftFailed)
            |> Stream.take 1
            |> Stream.runCollect
            |> Effect.run ()
        // Same shape through buffer: Ok.
        let! buffered =
            left |> Stream.buffer 1
            |> Stream.mapEffect (after leftFailed)
            |> Stream.take 1 |> Stream.runCollect |> Effect.run ()
        Assert.Equal(Ok [ 1 ], buffered)
        Assert.Equal("Ok [(1, 1)]", sprintf "%A" result)
      })

/// The right stream ends the zip with a typed error; the left one, cancelled, fails later.
[<Fact>]
let ``P5 zip reports the error of the stream that ended it`` () =
    guard 10.0 (fun () ->
      task {
        let rightFailed = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let left: Stream<unit, string, int> =
            Stream.fromEffect (Effect(fun _ ct -> task {
                do! rightFailed.Task
                try do! Task.Delay(-1, ct) with _ -> ()
                return Error "L" }))
        let right: Stream<unit, string, int> =
            Stream.fromEffect (Effect(fun _ _ ->
                rightFailed.TrySetResult() |> ignore
                Task.FromResult(Error "R")))
        let! result = Stream.zip left right |> Stream.runCollect |> Effect.run ()
        Assert.Equal(Error "R", result)
      })

/// merge |> take 1: the other stream, cancelled after the stop, then ends with a typed error.
[<Fact>]
let ``P6 merge then take ignores a typed error that comes after the stop`` () =
    guard 10.0 (fun () ->
      task {
        let consumerGot = TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        let late: Stream<unit, string, int> =
            Stream.fromEffect (Effect(fun _ _ -> task {
                do! consumerGot.Task
                return Error "late" }))
        let! result =
            Stream.merge (Stream.fromList [ 1 ]) late
            |> Stream.tap (fun _ -> consumerGot.TrySetResult() |> ignore)
            |> Stream.take 1
            |> Stream.runCollect
            |> Effect.run ()
        Assert.Equal("Ok [1]", sprintf "%A" result)
      })
