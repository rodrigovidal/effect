module Eff.Tests.StreamTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type StreamError = StreamFailed of string

// ── Constructors ────────────────────────────────────────────────

[<Fact>]
let ``empty stream produces no items`` () =
    task {
        let! result =
            Stream.empty<unit, StreamError, int>
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [], result)
    }

[<Fact>]
let ``succeed produces one item`` () =
    task {
        let! result =
            Stream.succeed 42
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 42 ], result)
    }

[<Fact>]
let ``fail produces error`` () =
    task {
        let! result =
            Stream.fail (StreamFailed "boom")
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "boom"), result)
    }

[<Fact>]
let ``fromList produces all items in order`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3 ], result)
    }

[<Fact>]
let ``fromSeq produces items lazily`` () =
    task {
        let! result =
            Stream.fromSeq (seq { 1..5 })
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3; 4; 5 ], result)
    }

[<Fact>]
let ``fromEffect wraps an effect as single-item stream`` () =
    task {
        let! result =
            Stream.fromEffect (Effect.succeed "hello")
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ "hello" ], result)
    }

[<Fact>]
let ``fromEffect propagates errors`` () =
    task {
        let! result =
            Stream.fromEffect (Effect.fail (StreamFailed "oops"))
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "oops"), result)
    }

[<Fact>]
let ``range produces sequential integers`` () =
    task {
        let! result =
            Stream.range 10 5
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 10; 11; 12; 13; 14 ], result)
    }

[<Fact>]
let ``unfold generates stream from state`` () =
    task {
        let! result =
            Stream.unfold 1 (fun n ->
                if n <= 5 then Some(n, n + 1)
                else None)
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3; 4; 5 ], result)
    }

// ── Transforms ──────────────────────────────────────────────────

[<Fact>]
let ``map transforms each item`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.map (fun x -> x * 10)
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 10; 20; 30 ], result)
    }

[<Fact>]
let ``filter keeps matching items`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4; 5 ]
            |> Stream.filter (fun x -> x % 2 = 0)
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 2; 4 ], result)
    }

[<Fact>]
let ``take limits the stream`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4; 5 ]
            |> Stream.take 3
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3 ], result)
    }

[<Fact>]
let ``drop skips initial items`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4; 5 ]
            |> Stream.drop 2
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 3; 4; 5 ], result)
    }

[<Fact>]
let ``takeWhile stops on predicate`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4; 5 ]
            |> Stream.takeWhile (fun x -> x < 4)
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3 ], result)
    }

[<Fact>]
let ``scan accumulates state`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.scan 0 (fun acc x -> acc + x)
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 0; 1; 3; 6 ], result)
    }

[<Fact>]
let ``concat joins two streams`` () =
    task {
        let! result =
            Stream.concat
                (Stream.fromList [ 1; 2 ])
                (Stream.fromList [ 3; 4 ])
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3; 4 ], result)
    }

[<Fact>]
let ``concat stops on first stream error`` () =
    task {
        let! result =
            Stream.concat
                (Stream.fail (StreamFailed "first"))
                (Stream.fromList [ 1; 2 ])
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "first"), result)
    }

[<Fact>]
let ``flatMap expands each item into a stream`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.flatMap (fun x ->
                Stream.fromList [ x; x * 10 ])
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 10; 2; 20; 3; 30 ], result)
    }

[<Fact>]
let ``mapError transforms stream errors`` () =
    task {
        let! result =
            Stream.fail (StreamFailed "inner")
            |> Stream.mapError (fun (StreamFailed msg) -> $"wrapped: {msg}")
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error "wrapped: inner", result)
    }

[<Fact>]
let ``grouped batches items`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4; 5 ]
            |> Stream.grouped 2
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ [ 1; 2 ]; [ 3; 4 ]; [ 5 ] ], result)
    }

[<Fact>]
let ``grouped with exact multiples`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4 ]
            |> Stream.grouped 2
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ [ 1; 2 ]; [ 3; 4 ] ], result)
    }

// ── Consumers ───────────────────────────────────────────────────

[<Fact>]
let ``runForEach executes side effect per item`` () =
    task {
        let mutable collected = []

        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.runForEach (fun x -> collected <- collected @ [ x ])
            |> Effect.run ()

        Assert.Equal(Ok(), result)
        Assert.Equal<int list>([ 1; 2; 3 ], collected)
    }

[<Fact>]
let ``runFold accumulates a result`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4; 5 ]
            |> Stream.runFold 0 (fun acc x -> acc + x)
            |> Effect.run ()

        Assert.Equal(Ok 15, result)
    }

[<Fact>]
let ``runDrain consumes without collecting`` () =
    task {
        let mutable count = 0

        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.tap (fun _ -> count <- count + 1)
            |> Stream.runDrain
            |> Effect.run ()

        Assert.Equal(Ok(), result)
        Assert.Equal(3, count)
    }

[<Fact>]
let ``runCount counts items`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4; 5 ]
            |> Stream.runCount
            |> Effect.run ()

        Assert.Equal(Ok 5, result)
    }

[<Fact>]
let ``runHead returns first item`` () =
    task {
        let! result =
            Stream.fromList [ 10; 20; 30 ]
            |> Stream.runHead
            |> Effect.run ()

        Assert.Equal(Ok(Some 10), result)
    }

[<Fact>]
let ``runHead returns None for empty stream`` () =
    task {
        let! result =
            Stream.empty<unit, StreamError, int>
            |> Stream.runHead
            |> Effect.run ()

        Assert.Equal(Ok None, result)
    }

[<Fact>]
let ``runLast returns last item`` () =
    task {
        let! result =
            Stream.fromList [ 10; 20; 30 ]
            |> Stream.runLast
            |> Effect.run ()

        Assert.Equal(Ok(Some 30), result)
    }

// ── Environment and errors ──────────────────────────────────────

[<Fact>]
let ``mapEffect uses environment`` () =
    task {
        let stream =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.mapEffect (fun x ->
                effect {
                    let! env = Effect.env<int, StreamError>
                    return x * env
                })

        let! result =
            stream
            |> Stream.runCollect
            |> Effect.run 10

        Assert.Equal(Ok [ 10; 20; 30 ], result)
    }

[<Fact>]
let ``mapEffect propagates errors`` () =
    task {
        let stream =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.mapEffect (fun x ->
                if x = 2 then Effect.fail (StreamFailed "bad")
                else Effect.succeed (x * 10))

        let! result =
            stream
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "bad"), result)
    }

// ── repeatEffect ────────────────────────────────────────────────

[<Fact>]
let ``repeatEffectN repeats N times`` () =
    task {
        let mutable count = 0

        let eff: Effect<unit, StreamError, int> =
            Effect(fun () _ ->
                task {
                    count <- count + 1
                    return (Ok count: Result<int, StreamError>)
                })

        let! result =
            Stream.repeatEffectN 3 eff
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3 ], result)
    }

// ── Cancellation ────────────────────────────────────────────────

[<Fact>]
let ``stream respects cancellation`` () =
    task {
        let mutable emitted = 0

        let infinite =
            Stream.unfold 0 (fun n -> Some(n, n + 1))

        let cts = new CancellationTokenSource()
        cts.CancelAfter(500)

        // Cancellation ends the stream with OperationCanceledException, not a partial Ok.
        let! _ =
            Assert.ThrowsAnyAsync<OperationCanceledException>(fun () ->
                infinite
                |> Stream.tap (fun _ -> emitted <- emitted + 1)
                |> Stream.runDrain
                |> Effect.runWithCancellation () cts.Token
                :> Task)

        // Should have stopped, not run forever
        Assert.True(emitted < 100000000)
    }

// ── Composition with take ───────────────────────────────────────

[<Fact>]
let ``take from infinite stream`` () =
    task {
        let! result =
            Stream.unfold 1 (fun n -> Some(n, n + 1))
            |> Stream.take 5
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3; 4; 5 ], result)
    }

[<Fact>]
let ``filter then take`` () =
    task {
        let! result =
            Stream.unfold 1 (fun n -> Some(n, n + 1))
            |> Stream.filter (fun x -> x % 2 = 0)
            |> Stream.take 3
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 2; 4; 6 ], result)
    }

[<Fact>]
let ``map then grouped then take`` () =
    task {
        let! result =
            Stream.range 1 10
            |> Stream.map (fun x -> x * x)
            |> Stream.grouped 3
            |> Stream.take 2
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ [ 1; 4; 9 ]; [ 16; 25; 36 ] ], result)
    }

// ── Queue integration ───────────────────────────────────────────

[<Fact>]
let ``toQueue pipes stream items into queue`` () =
    task {
        let program: Effect<unit, StreamError, int list> =
            effect {
                let! q = Queue.bounded<unit, StreamError, int> 10

                do!
                    Stream.fromList [ 1; 2; 3 ]
                    |> Stream.toQueue q

                let! a = Queue.take q
                let! b = Queue.take q
                let! c = Queue.take q
                return [ a; b; c ]
            }

        let! result = Effect.run () program
        Assert.Equal(Ok [ 1; 2; 3 ], result)
    }

// ── Regression tests for review fixes ───────────────────────────

[<Fact>]
let ``grouped does not emit partial buffer on upstream error`` () =
    task {
        let stream =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.flatMap (fun x ->
                if x = 3 then Stream.fail (StreamFailed "boom")
                else Stream.succeed x)
            |> Stream.grouped 5

        let! result =
            stream
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "boom"), result)
    }

[<Fact>]
let ``mapEffect cancels infinite upstream on error`` () =
    task {
        let mutable count = 0

        let infinite = Stream.unfold 0 (fun n -> Some(n, n + 1))

        let stream =
            infinite
            |> Stream.mapEffect (fun x ->
                count <- count + 1
                if x = 5 then Effect.fail (StreamFailed "stop")
                else Effect.succeed (x * 10))

        let! result =
            stream
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "stop"), result)
        Assert.True(count <= 10, $"Expected upstream to stop quickly, but count was {count}")
    }

[<Fact>]
let ``flatMap cancels infinite upstream on inner error`` () =
    task {
        let mutable outerCount = 0

        let infinite = Stream.unfold 0 (fun n -> Some(n, n + 1))

        let stream =
            infinite
            |> Stream.flatMap (fun x ->
                outerCount <- outerCount + 1
                if x = 3 then Stream.fail (StreamFailed "inner-error")
                else Stream.succeed (x * 10))

        let! result =
            stream
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "inner-error"), result)
        Assert.True(outerCount <= 10, $"Expected upstream to stop quickly, but count was {outerCount}")
    }

[<Fact>]
let ``runForEachEffect cancels infinite upstream on error`` () =
    task {
        let mutable count = 0

        let infinite = Stream.unfold 0 (fun n -> Some(n, n + 1))

        let! result =
            infinite
            |> Stream.runForEachEffect (fun x ->
                count <- count + 1
                if x = 5 then Effect.fail (StreamFailed "stop")
                else Effect.succeed ())
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "stop"), result)
        Assert.True(count <= 10, $"Expected upstream to stop quickly, but count was {count}")
    }

[<Fact>]
let ``filterEffect keeps matching items`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3; 4; 5 ]
            |> Stream.filterEffect (fun x ->
                Effect.succeed (x % 2 = 0))
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 2; 4 ], result)
    }

[<Fact>]
let ``filterEffect propagates errors`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.filterEffect (fun x ->
                if x = 2 then Effect.fail (StreamFailed "bad")
                else Effect.succeed true)
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "bad"), result)
    }

[<Fact>]
let ``throttle adds delay between items`` () =
    task {
        let sw = System.Diagnostics.Stopwatch.StartNew()

        let! result =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.throttle (TimeSpan.FromMilliseconds 30.0)
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3 ], result)
        Assert.True(sw.ElapsedMilliseconds >= 60L, $"Expected >= 60ms, got {sw.ElapsedMilliseconds}")
    }

[<Fact>]
let ``repeatEffect produces items until error`` () =
    task {
        let mutable count = 0

        let eff: Effect<unit, StreamError, int> =
            Effect(fun () _ ->
                task {
                    count <- count + 1
                    if count > 3 then
                        return Error (StreamFailed "done")
                    else
                        return (Ok count: Result<int, StreamError>)
                })

        let! result =
            Stream.repeatEffect eff
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "done"), result)
    }

[<Fact>]
let ``fromQueue reads items as they arrive`` () =
    task {
        let program: Effect<unit, StreamError, int list> =
            effect {
                let! q = Queue.bounded<unit, StreamError, int> 10

                let producer =
                    effect {
                        do! Queue.put 1 q
                        do! Queue.put 2 q
                        do! Queue.put 3 q
                    }

                let! fiber = EffectConcurrency.fork () producer

                let! items =
                    Stream.fromQueue q
                    |> Stream.take 3
                    |> Stream.runCollect

                let! _ = Fiber.join fiber
                return items
            }

        let! result = Effect.run () program
        Assert.Equal(Ok [ 1; 2; 3 ], result)
    }

[<Fact>]
let ``runLast returns None for empty stream`` () =
    task {
        let! result =
            Stream.empty<unit, StreamError, int>
            |> Stream.runLast
            |> Effect.run ()

        Assert.Equal(Ok None, result)
    }

[<Fact>]
let ``tap executes side effect per item`` () =
    task {
        let mutable sum = 0

        let! result =
            Stream.fromList [ 10; 20; 30 ]
            |> Stream.tap (fun x -> sum <- sum + x)
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 10; 20; 30 ], result)
        Assert.Equal(60, sum)
    }

[<Fact>]
let ``repeatEffect error path`` () =
    task {
        let mutable count = 0

        let eff: Effect<unit, StreamError, int> =
            Effect(fun () _ ->
                task {
                    count <- count + 1
                    if count <= 2 then return (Ok count: Result<int, StreamError>)
                    else return Error(StreamFailed "enough")
                })

        let! result =
            Stream.repeatEffect eff
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "enough"), result)
    }

[<Fact>]
let ``repeatEffectN error stops early`` () =
    task {
        let mutable count = 0

        let eff: Effect<unit, StreamError, int> =
            Effect(fun () _ ->
                task {
                    count <- count + 1
                    if count = 2 then return Error(StreamFailed "mid")
                    else return (Ok count: Result<int, StreamError>)
                })

        let! result =
            Stream.repeatEffectN 5 eff
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "mid"), result)
    }

[<Fact>]
let ``mapError on Ok stream passes through`` () =
    task {
        let! result =
            Stream.fromList [ 1; 2 ]
            |> Stream.mapError (fun (e: StreamError) -> $"wrapped")
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2 ], result)
    }

[<Fact>]
let ``runFold propagates error`` () =
    task {
        let stream =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.flatMap (fun x ->
                if x = 2 then Stream.fail (StreamFailed "mid")
                else Stream.succeed x)

        let! result =
            stream
            |> Stream.runFold 0 (fun acc x -> acc + x)
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "mid"), result)
    }

[<Fact>]
let ``runCount propagates error`` () =
    task {
        let stream =
            Stream.fromList [ 1; 2; 3 ]
            |> Stream.flatMap (fun x ->
                if x = 2 then Stream.fail (StreamFailed "mid")
                else Stream.succeed x)

        let! result =
            stream
            |> Stream.runCount
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "mid"), result)
    }

[<Fact>]
let ``runHead propagates error from stream`` () =
    task {
        let! result =
            Stream.fail (StreamFailed "head-err")
            |> Stream.runHead
            |> Effect.run ()

        Assert.Equal(Error(StreamFailed "head-err"), result)
    }

[<Fact>]
let ``mergeAll with single stream returns that stream`` () =
    task {
        let! result =
            Stream.mergeAll [ Stream.fromList [ 1; 2; 3 ] ]
            |> Stream.runCollect
            |> Effect.run ()

        Assert.Equal(Ok [ 1; 2; 3 ], result)
    }
