module Eff.Tests.StreamFanOutTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type FanError = Boom of string

let private run (eff: Effect<unit, FanError, 'A>) = Effect.run () eff

/// Waits (up to 5 s) until condition holds.
let private eventually (condition: unit -> bool) =
    task {
        let mutable waited = 0

        while not (condition ()) && waited < 5000 do
            do! Task.Delay 1
            waited <- waited + 1

        Assert.True(condition (), "the condition never held")
    }

let private both (b1: Stream<unit, FanError, 'A>) (b2: Stream<unit, FanError, 'A>) =
    EffectConcurrency.zipPar (Effect.either (Stream.runCollect b1)) (Effect.either (Stream.runCollect b2))

/// An endless stream of 1, 2, 3, ... that records when it ended.
let private endless (ended: int ref) : Stream<unit, FanError, int> =
    Stream.unfold 1 (fun i -> Some(i, i + 1))
    |> Stream.ensuring (Effect(fun _ _ -> Interlocked.Increment(&ended.contents) |> ignore; Task.FromResult(Ok())))

// ── broadcast ──────────────────────────────────────────────────

[<Fact>]
let ``broadcast gives every branch every item in order`` () =
    task {
        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = Stream.range 0 100 |> Stream.broadcast 3 4 scope

                    return!
                        branches
                        |> List.mapi (fun i b -> b |> Stream.map (fun x -> i, x))
                        |> Stream.mergeAll
                        |> Stream.runCollect
                })
            |> run

        match result with
        | Ok items ->
            for i in 0..2 do
                let got = items |> List.filter (fst >> (=) i) |> List.map snd
                Assert.Equal<int list>([ 0..99 ], got)
        | Error e -> failwith $"{e}"
    }

[<Fact>]
let ``zipping two branches pairs each item with itself`` () =
    task {
        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = Stream.range 0 50 |> Stream.broadcast 2 1 scope
                    return! Stream.zip branches.[0] branches.[1] |> Stream.runCollect
                })
            |> run

        Assert.Equal(Ok [ for i in 0..49 -> i, i ], result)
    }

[<Fact>]
let ``the upstream waits for the slowest branch`` () =
    task {
        let produced = ref 0
        let gate = TaskCompletionSource()

        let upstream =
            Stream.range 1 100 |> Stream.tap (fun _ -> Interlocked.Increment(&produced.contents) |> ignore)

        let running =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = upstream |> Stream.broadcast 2 2 scope
                    let fast = branches.[0]

                    let slow =
                        branches.[1]
                        |> Stream.mapEffect (fun x ->
                            Effect.fromTask (fun () ->
                                task {
                                    do! gate.Task
                                    return x
                                }))

                    return! both fast slow
                })
            |> run

        // The slow branch holds item 1, its buffer items 2 and 3; the upstream waits on item 4.
        do! eventually (fun () -> Volatile.Read(&produced.contents) = 4)
        do! Task.Delay 50
        Assert.Equal(4, Volatile.Read(&produced.contents))
        gate.SetResult()

        match! running with
        | Ok(Ok a, Ok b) ->
            Assert.Equal<int list>([ 1..100 ], a)
            Assert.Equal<int list>([ 1..100 ], b)
        | other -> failwith $"{other}"
    }

[<Fact>]
let ``a branch that stops early holds nobody back`` () =
    task {
        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = Stream.range 1 200 |> Stream.broadcast 2 1 scope
                    return! both (branches.[0] |> Stream.take 1) branches.[1]
                })
            |> run

        match result with
        | Ok(Ok first, Ok all) ->
            Assert.Equal<int list>([ 1 ], first)
            Assert.Equal<int list>([ 1..200 ], all)
        | other -> failwith $"{other}"
    }

[<Fact>]
let ``once every branch stops the upstream is cancelled and awaited`` () =
    task {
        let ended = ref 0

        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = endless ended |> Stream.broadcast 2 4 scope
                    let! pair = both (branches.[0] |> Stream.take 2) (branches.[1] |> Stream.take 3)
                    // The last branch to stop has waited for the upstream.
                    return pair, Volatile.Read(&ended.contents)
                })
            |> run

        match result with
        | Ok((Ok a, Ok b), endedBefore) ->
            Assert.Equal<int list>([ 1; 2 ], a)
            Assert.Equal<int list>([ 1; 2; 3 ], b)
            Assert.Equal(1, endedBefore)
        | other -> failwith $"{other}"
    }

[<Fact>]
let ``every branch gets the upstream's typed error after its items`` () =
    task {
        let upstream = Stream.concat (Stream.fromList [ 1; 2 ]) (Stream.fail (Boom "x"))

        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = upstream |> Stream.broadcast 2 4 scope
                    let recover b = b |> Stream.catchAll (fun _ -> Stream.succeed -1)
                    return! both (recover branches.[0]) (recover branches.[1])
                })
            |> run

        Assert.Equal(Ok(Ok [ 1; 2; -1 ], Ok [ 1; 2; -1 ]), result)
    }

[<Fact>]
let ``every branch gets the upstream's defect`` () =
    task {
        let upstream =
            Stream.concat (Stream.fromList [ 1 ]) (Stream.fromEffect (Effect(fun _ _ -> raise (InvalidOperationException "died"))))

        let seen = ref 0

        let collect (b: Stream<unit, FanError, int>) =
            Effect(fun r ct ->
                task {
                    try
                        let (Effect f) = Stream.runCollect b
                        return! f r ct
                    with :? InvalidOperationException ->
                        Interlocked.Increment(&seen.contents) |> ignore
                        return Ok []
                })

        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = upstream |> Stream.broadcast 2 4 scope
                    return! EffectConcurrency.zipPar (collect branches.[0]) (collect branches.[1])
                })
            |> run

        Assert.Equal(Ok([], []), result)
        Assert.Equal(2, seen.Value)
    }

[<Fact>]
let ``closing the scope reports a defect no branch saw`` () =
    task {
        let upstream: Stream<unit, FanError, int> =
            Stream.fromEffect (Effect(fun _ _ -> raise (InvalidOperationException "died")))

        let eff =
            Effect.scoped (fun scope ->
                effect {
                    let! _ = upstream |> Stream.broadcast 1 1 scope
                    return ()
                })

        let! ex = Assert.ThrowsAsync<InvalidOperationException>(fun () -> run eff :> Task)
        Assert.Equal("died", ex.Message)
    }

[<Fact>]
let ``closing the scope stops an upstream waiting for a branch never run`` () =
    task {
        let ended = ref 0

        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = endless ended |> Stream.broadcast 2 2 scope
                    return! branches.[0] |> Stream.take 3 |> Stream.runCollect
                })
            |> run

        Assert.Equal(Ok [ 1; 2; 3 ], result)
        Assert.Equal(1, ended.Value)
    }

[<Fact>]
let ``a branch runs only once`` () =
    task {
        let eff =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = Stream.range 0 3 |> Stream.broadcast 1 4 scope
                    let! _ = branches.[0] |> Stream.runCollect
                    return! branches.[0] |> Stream.runCollect
                })

        let! _ = Assert.ThrowsAsync<InvalidOperationException>(fun () -> run eff :> Task)
        ()
    }

[<Fact>]
let ``a cancelled branch leaves the others reading`` () =
    task {
        use cts = new CancellationTokenSource()

        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! branches = Stream.range 1 20 |> Stream.broadcast 2 1 scope

                    let cancelled =
                        Effect(fun r _ ->
                            task {
                                cts.Cancel()
                                let (Effect f) = branches.[0] |> Stream.runCollect

                                try
                                    return! f r cts.Token
                                with :? OperationCanceledException ->
                                    return Ok []
                            })

                    return! EffectConcurrency.zipPar cancelled (branches.[1] |> Stream.runCollect)
                })
            |> run

        Assert.Equal(Ok([], [ 1..20 ]), result)
    }

[<Fact>]
let ``broadcast checks its arguments`` () =
    Assert.Throws<ArgumentOutOfRangeException>(fun () ->
        Stream.range 0 1 |> Stream.broadcast 0 1 Unchecked.defaultof<Scope<unit, FanError>> |> ignore)
    |> ignore

// ── partition ──────────────────────────────────────────────────

[<Fact>]
let ``partition splits the items in order`` () =
    task {
        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! evens, odds = Stream.range 0 100 |> Stream.partition (fun x -> x % 2 = 0) 2 scope
                    return! both evens odds
                })
            |> run

        Assert.Equal(Ok(Ok [ for i in 0..49 -> i * 2 ], Ok [ for i in 0..49 -> i * 2 + 1 ]), result)
    }

[<Fact>]
let ``partition drops the items of a side that stopped`` () =
    task {
        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! evens, odds = Stream.range 0 100 |> Stream.partition (fun x -> x % 2 = 0) 1 scope
                    return! both (evens |> Stream.take 1) odds
                })
            |> run

        Assert.Equal(Ok(Ok [ 0 ], Ok [ for i in 0..49 -> i * 2 + 1 ]), result)
    }

[<Fact>]
let ``partition gives both sides the upstream's typed error`` () =
    task {
        let upstream = Stream.concat (Stream.fromList [ 1; 2; 3 ]) (Stream.fail (Boom "x"))

        let! result =
            Effect.scoped (fun scope ->
                effect {
                    let! evens, odds = upstream |> Stream.partition (fun x -> x % 2 = 0) 4 scope
                    return! both evens odds
                })
            |> run

        Assert.Equal(Ok(Error(Boom "x"), Error(Boom "x")), result)
    }

[<Fact>]
let ``partition under a test clock keeps the timing of the upstream`` () =
    task {
        let clock = TestClock()

        let upstream =
            Stream.range 1 4
            |> Stream.mapEffect (fun x -> Effect.sleepTimeSpan (TimeSpan.FromSeconds 1.0) |> Effect.map (fun () -> x))

        let running =
            Effect.scoped (fun scope ->
                effect {
                    let! small, big = upstream |> Stream.partition (fun x -> x <= 2) 1 scope
                    return! both small big
                })
            |> Clock.withClock (clock :> IClock)
            |> run

        for _ in 1..4 do
            let! _ = clock.WaitForSleepers 1
            clock.Advance(TimeSpan.FromSeconds 1.0)

        let! result = running
        Assert.Equal(Ok(Ok [ 1; 2 ], Ok [ 3; 4 ]), result)
    }
