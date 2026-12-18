module Eff.Tests.StreamOperatorTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private collect (stream: Stream<unit, string, 'A>) = stream |> Stream.runCollect |> Effect.run ()

let private delay (ms: int) : Effect<unit, string, unit> = Effect.fromTask (fun () -> task { do! Task.Delay ms })

[<Fact>]
let ``choose, dropWhile, takeUntil, distinctUntilChanged, zipWithIndex`` () =
    task {
        let! a = Stream.fromList [ 1..6 ] |> Stream.choose (fun x -> if x % 2 = 0 then Some(x * 10) else None) |> collect
        Assert.Equal(Ok [ 20; 40; 60 ], a)

        let! b = Stream.fromList [ 1; 2; 5; 1 ] |> Stream.dropWhile (fun x -> x < 3) |> collect
        Assert.Equal(Ok [ 5; 1 ], b)

        let! c = Stream.range 1 1000 |> Stream.takeUntil (fun x -> x = 3) |> collect
        Assert.Equal(Ok [ 1; 2; 3 ], c)

        let! d = Stream.fromList [ 1; 1; 2; 2; 1; 3; 3 ] |> Stream.distinctUntilChanged |> collect
        Assert.Equal(Ok [ 1; 2; 1; 3 ], d)

        let! e = Stream.fromList [ "a"; "b" ] |> Stream.zipWithIndex |> collect
        Assert.Equal(Ok [ ("a", 0L); ("b", 1L) ], e)
    }

[<Fact>]
let ``catchAll continues with the handler's stream after the items already emitted`` () =
    task {
        let failing = Stream.concat (Stream.fromList [ 1; 2 ]) (Stream.fail "boom")
        let! result = failing |> Stream.catchAll (fun e -> Stream.succeed (if e = "boom" then 99 else 0)) |> collect
        Assert.Equal((Ok [ 1; 2; 99 ]: Result<int list, string>), result)
    }

[<Fact>]
let ``ensuring runs when the consumer stops early and when the stream fails`` () =
    task {
        let mutable runs = 0
        let finalizer = effect { runs <- runs + 1 }

        let! early = Stream.range 1 1_000_000 |> Stream.ensuring finalizer |> Stream.take 2 |> collect
        Assert.Equal(Ok [ 1; 2 ], early)
        Assert.Equal(1, runs)

        let! failed = Stream.fail "boom" |> Stream.ensuring finalizer |> collect
        Assert.Equal((Error "boom": Result<int list, string>), failed)
        Assert.Equal(2, runs)
    }

[<Fact>]
let ``acquireRelease releases when the stream ends, and not when acquire fails`` () =
    task {
        let log = ResizeArray<string>()

        let stream =
            Stream.acquireRelease
                (effect {
                    log.Add "open"
                    return [ 1..100 ]
                })
                (fun _ -> effect { log.Add "close" })
                Stream.fromList

        let! taken = stream |> Stream.take 3 |> collect
        Assert.Equal(Ok [ 1; 2; 3 ], taken)
        Assert.Equal<string list>([ "open"; "close" ], List.ofSeq log)

        log.Clear()

        let! failed =
            Stream.acquireRelease (Effect.fail "no") (fun _ -> effect { log.Add "close" }) (fun (_: int) -> Stream.succeed 1)
            |> collect

        Assert.Equal(Error "no", failed)
        Assert.Empty(log)
    }

[<Fact>]
let ``buffer keeps the items and their order, and delivers them before a failure`` () =
    task {
        let! all = Stream.range 1 5000 |> Stream.buffer 16 |> collect
        Assert.Equal(Ok [ 1..5000 ], all)

        let failing = Stream.concat (Stream.fromList [ 1; 2; 3 ]) (Stream.fail "boom")
        let seen = ResizeArray()
        let! result = failing |> Stream.buffer 8 |> Stream.runForEach seen.Add |> Effect.run ()
        Assert.Equal(Error "boom", result)
        Assert.Equal<int list>([ 1; 2; 3 ], List.ofSeq seen)
    }

[<Fact>]
let ``buffer cancels and awaits an endless upstream when the consumer stops`` () =
    task {
        let mutable running = 0

        let endless: Stream<unit, string, int> =
            Stream.repeatEffect (Effect.succeed 1) |> Stream.ensuring (effect { running <- running - 1 })

        running <- 1
        let! result = endless |> Stream.buffer 4 |> Stream.take 10 |> Stream.runCount |> Effect.run ()
        Assert.Equal(Ok 10, result)
        Assert.Equal(0, running)
    }

[<Fact>]
let ``buffer lets a defect of the upstream through`` () =
    task {
        let dies: Stream<unit, string, int> = Stream.fromEffect (Effect.fromTask (fun () -> failwith "defect"))
        let! ex = Assert.ThrowsAsync<Exception>(fun () -> dies |> Stream.buffer 2 |> collect :> Task)
        Assert.Equal("defect", ex.Message)
    }

[<Fact>]
let ``zip pairs items and ends with the shorter stream`` () =
    task {
        let! pairs = Stream.zip (Stream.fromList [ 1; 2; 3 ]) (Stream.fromList [ "a"; "b" ]) |> collect
        Assert.Equal(Ok [ (1, "a"); (2, "b") ], pairs)

        let! withEndless = Stream.zipWith (+) (Stream.repeatEffect (Effect.succeed 10)) (Stream.fromList [ 1; 2 ]) |> collect
        Assert.Equal(Ok [ 11; 12 ], withEndless)

        let! stopped = Stream.zip (Stream.range 1 1_000_000) (Stream.range 1 1_000_000) |> Stream.take 3 |> collect
        Assert.Equal(Ok [ (1, 1); (2, 2); (3, 3) ], stopped)
    }

[<Fact>]
let ``zip ends with the error of the stream that failed`` () =
    task {
        let failing = Stream.concat (Stream.fromList [ 1 ]) (Stream.fail "boom")
        let! result = Stream.zip failing (Stream.repeatEffect (Effect.succeed "x")) |> collect
        Assert.Equal(Error "boom", result)
    }

[<Fact>]
let ``mapEffectPar keeps the order of the items`` () =
    task {
        // Later items finish first.
        let! result = Stream.range 1 8 |> Stream.mapEffectPar 4 (fun i -> effect {
                          do! delay ((9 - i) * 3)
                          return i * 10
                      }) |> collect

        Assert.Equal(Ok [ 10..10..80 ], result)
    }

[<Fact>]
let ``mapEffectPar runs at most maxParallel items at once`` () =
    task {
        let mutable running = 0
        let mutable most = 0
        let gate = obj ()

        let! result =
            Stream.range 1 40
            |> Stream.mapEffectPar 3 (fun i -> effect {
                let now = Interlocked.Increment(&running)
                lock gate (fun () -> most <- max most now)
                do! delay 1
                Interlocked.Decrement(&running) |> ignore
                return i
            })
            |> Stream.runCount
            |> Effect.run ()

        Assert.Equal(Ok 40, result)
        Assert.InRange(most, 1, 3)
        Assert.Equal(0, running)
    }

[<Fact>]
let ``mapEffectPar fails with the first failure, even behind an item that never ends`` () =
    task {
        let mutable cancelled = 0

        let item i =
            if i = 1 then
                // Never ends unless cancelled.
                Effect(fun _ ct -> task {
                    try
                        do! Task.Delay(-1, ct)
                        return Ok 0
                    with :? OperationCanceledException ->
                        Interlocked.Increment(&cancelled) |> ignore
                        return raise (OperationCanceledException ct)
                })
            else
                Effect.fail $"item {i}"

        let! result = Stream.fromList [ 1; 2 ] |> Stream.mapEffectPar 2 item |> collect
        Assert.Equal((Error "item 2": Result<int list, string>), result)
        Assert.Equal(1, cancelled)
    }

[<Fact>]
let ``mapEffectPar lets a defect through and cancels the rest`` () =
    task {
        let item i : Effect<unit, string, int> =
            if i = 3 then Effect.fromTask (fun () -> failwith "defect")
            else Effect(fun _ ct -> task {
                     do! Task.Delay(-1, ct)
                     return Ok i
                 })

        let! ex = Assert.ThrowsAsync<Exception>(fun () -> Stream.range 1 5 |> Stream.mapEffectPar 5 item |> collect :> Task)
        Assert.Equal("defect", ex.Message)
    }

[<Fact>]
let ``invalid sizes are defects when the stream runs`` () =
    task {
        let buffered = Stream.fromList [ 1 ] |> Stream.buffer 0
        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () -> collect buffered :> Task)
        let mapped = Stream.fromList [ 1 ] |> Stream.mapEffectPar 0 Effect.succeed
        let! _ = Assert.ThrowsAsync<ArgumentOutOfRangeException>(fun () -> collect mapped :> Task)
        ()
    }

[<Fact>]
let ``mapEffectPar has awaited every item in flight when it ends`` () =
    task {
        let mutable running = 0

        // Items after the first wait until cancelled, then take a while to clean up.
        let item i : Effect<unit, string, int> =
            Effect(fun _ ct -> task {
                Interlocked.Increment(&running) |> ignore

                try
                    if i > 1 then
                        try
                            do! Task.Delay(-1, ct)
                        with :? OperationCanceledException ->
                            do! Task.Delay(50, CancellationToken.None)

                    return Ok i
                finally
                    Interlocked.Decrement(&running) |> ignore
            })

        // The consumer stops after the first item.
        let! first = Stream.range 1 4 |> Stream.mapEffectPar 4 item |> Stream.runHead |> Effect.run ()
        Assert.Equal(Ok(Some 1), first)
        Assert.Equal(0, Volatile.Read(&running))

        // A failure stops the stream.
        let failing i = if i = 4 then Effect.fail "boom" else item i
        let! failed = Stream.range 1 4 |> Stream.mapEffectPar 4 failing |> Stream.runDrain |> Effect.run ()
        Assert.Equal(Error "boom", failed)
        Assert.Equal(0, Volatile.Read(&running))
    }

[<Fact>]
let ``zip does not hide a failure of the stream that did not end it`` () =
    task {
        // The right stream dies at once; the left one ends without items after waiting for it.
        let rightDied = TaskCompletionSource<unit>()

        let dies: Stream<unit, string, int> =
            Stream.fromEffect (Effect.fromTask (fun () -> task {
                rightDied.SetResult(())
                return failwith "defect"
            }))

        let endsAfter: Stream<unit, string, int> =
            Stream.fromEffect (Effect.fromTask (fun () -> rightDied.Task)) |> Stream.filter (fun _ -> false) |> Stream.map (fun () -> 0)

        let! ex = Assert.ThrowsAsync<Exception>(fun () -> Stream.zip endsAfter dies |> collect :> Task)
        Assert.Equal("defect", ex.Message)

        // Same with a typed error.
        let rightFailed = TaskCompletionSource<unit>()

        let fails: Stream<unit, string, int> =
            Stream.fromEffect (Effect.fromTask (fun () -> task { rightFailed.SetResult(()) }) |> Effect.flatMap (fun () -> Effect.fail "boom"))

        let endsAfterFailure: Stream<unit, string, int> =
            Stream.fromEffect (Effect.fromTask (fun () -> rightFailed.Task)) |> Stream.filter (fun _ -> false) |> Stream.map (fun () -> 0)

        let! result = Stream.zip endsAfterFailure fails |> collect
        Assert.Equal(Error "boom", result)
    }
