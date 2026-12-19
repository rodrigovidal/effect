module Eff.Tests.Round6ReviewTests

open System
open System.Collections.Concurrent
open System.Reflection
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private guard (t: Task) = t.WaitAsync(TimeSpan.FromSeconds 10.0)

/// LinkedSource's static dictionary of live token sources, by reflection.
let private liveTokens () : ConcurrentDictionary<CancellationToken, obj> option =
    let t = typeof<Ref<int>>.Assembly.GetType("Eff.LinkedSource")
    let f =
        t.GetFields(BindingFlags.Static ||| BindingFlags.NonPublic ||| BindingFlags.Public)
        |> Array.find (fun f -> f.FieldType.Name.StartsWith "ConcurrentDictionary")
    let d = f.GetValue(null)
    let keys = d.GetType().GetProperty("Keys").GetValue(d) :?> System.Collections.Generic.ICollection<CancellationToken>
    let copy = ConcurrentDictionary<CancellationToken, obj>()
    for k in keys do copy.[k] <- null
    Some copy

let private isLive (token: CancellationToken) =
    let t = typeof<Ref<int>>.Assembly.GetType("Eff.LinkedSource")
    let f =
        t.GetFields(BindingFlags.Static ||| BindingFlags.NonPublic ||| BindingFlags.Public)
        |> Array.find (fun f -> f.FieldType.Name.StartsWith "ConcurrentDictionary")
    let d = f.GetValue(null)
    d.GetType().GetMethod("ContainsKey").Invoke(d, [| box token |]) :?> bool

let private captureToken (bag: ConcurrentBag<CancellationToken>) : Effect<unit, string, unit> =
    Effect(fun _ ct ->
        bag.Add ct
        Task.FromResult(Ok()))

/// Waits (without wall-clock assumptions beyond the 10 s guard) until cond holds.
let private eventually (cond: unit -> bool) =
    task {
        let sw = Diagnostics.Stopwatch.StartNew()
        while not (cond ()) && sw.Elapsed < TimeSpan.FromSeconds 10.0 do
            do! Task.Delay 5
        return cond ()
    }

// ── LinkedSource: no entries left after combinators and fibers end ─────────────────

[<Fact>]
let ``R6 every combinator and fiber token is released once everything ended`` () =
    task {
        let bag = ConcurrentBag<CancellationToken>()
        let cap = captureToken bag

        let failing: Effect<unit, string, unit> = cap |> Effect.flatMap (fun () -> Effect.fail "x")
        let dying: Effect<unit, string, unit> = cap |> Effect.flatMap (fun () -> failwith "boom")

        let program: Effect<unit, string, unit> =
            effect {
                let! _ = EffectConcurrency.zipPar cap cap
                let! _ = EffectConcurrency.zipPar failing cap |> Effect.catchAll (fun _ -> Effect.succeed ((), ()))
                let! _ = EffectConcurrency.raceFirst [ cap; cap; cap ]
                let! _ = EffectConcurrency.raceAll [ failing; cap ]
                let! _ = EffectConcurrency.raceAll [ failing; failing ] |> Effect.catchAll (fun _ -> Effect.succeed ())
                let! _ = EffectConcurrency.forEachPar 3 [ 1..10 ] (fun _ -> cap)
                let! _ = EffectConcurrency.forEachPar 3 [ 1..10 ] (fun i -> if i = 5 then failing else cap) |> Effect.catchAll (fun _ -> Effect.succeed [])
                let! _ = EffectConcurrency.timeout (TimeSpan.FromMinutes 1.0) cap
                let! _ = EffectConcurrency.supervised [ cap; cap ] cap
                let! f1 = EffectConcurrency.forkEffect cap
                let! _ = Fiber.join f1
                let! f2 = EffectConcurrency.forkEffect (cap |> Effect.flatMap (fun () -> EffectConcurrency.forkEffect cap) |> Effect.flatMap Fiber.join)
                let! _ = Fiber.join f2
                let! f3 = EffectConcurrency.forkDaemon (Effect.sleep -1: Effect<unit, string, unit>)
                do! Fiber.interrupt f3
                let! f4 = EffectConcurrency.forkEffect dying
                let! _ = Fiber.await f4 |> fun e -> Effect(fun r ct -> task { let (Effect g) = e in try return! g r ct with _ -> return Ok None })
                return ()
            }

        let! r = Effect.run () program |> fun t -> t.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok(), r)

        let tokens = bag.ToArray()
        Assert.NotEmpty tokens
        let! allGone = eventually (fun () -> tokens |> Array.forall (fun t -> not (isLive t)))
        let leaked = tokens |> Array.filter isLive |> Array.length
        Assert.True(allGone, $"{leaked} of {tokens.Length} token sources were left in LinkedSource's dictionary")
    }

[<Fact>]
let ``R6 tokens are released after a cancellation storm`` () =
    task {
        let bag = ConcurrentBag<CancellationToken>()
        let cap = captureToken bag
        let rnd = Random(7)

        for round in 1..200 do
            use cts = new CancellationTokenSource()
            let sleepy: Effect<unit, string, unit> = cap |> Effect.flatMap (fun () -> Effect.sleep -1)

            let nested: Effect<unit, string, unit> =
                effect {
                    let! a = EffectConcurrency.forkEffect sleepy
                    let! b = EffectConcurrency.forkEffect (cap |> Effect.flatMap (fun () -> EffectConcurrency.forkEffect sleepy) |> Effect.flatMap Fiber.join)
                    let! _ = EffectConcurrency.zipPar sleepy (EffectConcurrency.raceFirst [ sleepy; sleepy ])
                    return ()
                }

            let t = nested |> Effect.runWithCancellation () cts.Token
            if rnd.Next 2 = 0 then do! Task.Yield()
            cts.Cancel()
            try do! guard t with :? OperationCanceledException -> ()

        let tokens = bag.ToArray()
        let! allGone = eventually (fun () -> tokens |> Array.forall (fun t -> not (isLive t)))
        let leaked = tokens |> Array.filter isLive |> Array.length
        Assert.True(allGone, $"{leaked} of {tokens.Length} token sources were left in LinkedSource's dictionary")
    }

// ── Semaphore: random acquire / cancel, permits conserved, FIFO ──────────────────

[<Fact>]
let ``R6 semaphore stress: permits never exceeded and all given back`` () =
    task {
        for round in 1..30 do
            let rnd = Random(round)
            let permits = rnd.Next(1, 5)
            let! s = Semaphore.make<unit, string> permits |> Effect.run ()
            let sem = match s with Ok s -> s | Error e -> failwith e
            let inUse = ref 0
            let maxSeen = ref 0

            let body n : Effect<unit, string, unit> =
                Effect(fun _ ct ->
                    task {
                        let now = Interlocked.Add(&inUse.contents, n)
                        let mutable m = Volatile.Read(&maxSeen.contents)
                        while now > m && Interlocked.CompareExchange(&maxSeen.contents, now, m) <> m do
                            m <- Volatile.Read(&maxSeen.contents)
                        do! Task.Yield()
                        Interlocked.Add(&inUse.contents, -n) |> ignore
                        return Ok()
                    })

            let tasks =
                [ for i in 1..200 ->
                      let n = rnd.Next(1, permits + 1)
                      let cts = new CancellationTokenSource()
                      let t = Semaphore.withPermits n sem (body n) |> Effect.runWithCancellation () cts.Token
                      if rnd.Next 3 = 0 then cts.Cancel()
                      task { try let! _ = t in () with :? OperationCanceledException -> () } :> Task ]

            do! guard (Task.WhenAll tasks)
            Assert.True(maxSeen.Value <= permits, $"{maxSeen.Value} permits in use of {permits}")
            Assert.Equal(permits, sem.Available)
    }

// ── raceAll: the winner's forked fibers ───────────────────────────────────────────

let private forksForever () : Effect<unit, string, Fiber<string, unit>> =
    EffectConcurrency.forkEffect (Effect.sleep -1: Effect<unit, string, unit>)

let private loser () : Effect<unit, string, Fiber<string, unit>> =
    Effect.sleep -1 |> Effect.flatMap (fun () -> forksForever ())

[<Fact>]
let ``R6 control: raceFirst keeps a fiber forked by the winner running`` () =
    task {
        use outer = new CancellationTokenSource()
        let! r = EffectConcurrency.raceFirst [ forksForever (); loser () ] |> Effect.runWithCancellation () outer.Token
        let fiber = match r with Ok f -> f | Error e -> failwith e
        // Give a wrongly cancelled fiber every chance to finish.
        let! _ = Task.WhenAny(fiber.Task :> Task, Task.Delay 200)
        Assert.Equal(Running, Fiber.status fiber)
        outer.Cancel()
        do! guard (task { try let! _ = fiber.Task in () with _ -> () })
    }

[<Fact>]
let ``R6 raceAll keeps a fiber forked by the winner running`` () =
    task {
        use outer = new CancellationTokenSource()
        let! r = EffectConcurrency.raceAll [ forksForever (); loser () ] |> Effect.runWithCancellation () outer.Token
        let fiber = match r with Ok f -> f | Error e -> failwith e
        // The race is over and nobody cancelled the caller: the winner's child must still run.
        Assert.False(fiber.CancellationSource.IsCancellationRequested, "raceAll interrupted the fiber its winner forked")
        Assert.Equal(Running, Fiber.status fiber)
        outer.Cancel()
        do! guard (task { try let! _ = fiber.Task in () with _ -> () })
    }

// ── Queue: cancelled takes never lose or duplicate items (control) ────────────────

[<Fact>]
let ``R6 queue stress: every item taken once or left in the queue, with cancelled takers`` () =
    task {
        for round in 1..20 do
            let rnd = Random(round)
            let! q = (if rnd.Next 2 = 0 then Queue.bounded<unit, string, int> (rnd.Next(1, 4)) else Queue.unbounded<unit, string, int> ()) |> Effect.run ()
            let q = match q with Ok q -> q | Error e -> failwith e
            let taken = ConcurrentBag<int>()
            let n = 500

            let takers =
                [ for _ in 1..8 ->
                      task {
                          let mutable go = true
                          while go do
                              use cts = new CancellationTokenSource()
                              let t = Queue.take q |> Effect.runWithCancellation () cts.Token
                              if rnd.Next 4 = 0 then cts.Cancel()
                              try
                                  match! t with
                                  | Ok -1 -> go <- false
                                  | Ok v -> taken.Add v
                                  | Error e -> failwith e
                              with :? OperationCanceledException -> ()
                      } :> Task ]

            let! _ = Effect.forEach [ 1..n ] (fun i -> Queue.put i q) |> Effect.run () |> fun t -> t.WaitAsync(TimeSpan.FromSeconds 10.0)
            for _ in 1..8 do
                let! _ = Queue.put -1 q |> Effect.run () |> fun t -> t.WaitAsync(TimeSpan.FromSeconds 10.0)
                ()
            do! guard (Task.WhenAll takers)

            let rest = ResizeArray()
            let mutable more = true
            while more do
                match! Queue.poll q |> Effect.run () with
                | Ok(Some v) when v <> -1 -> rest.Add v
                | Ok(Some _) -> ()
                | _ -> more <- false

            let all = Seq.append taken rest |> Seq.sort |> List.ofSeq
            Assert.Equal<int list>([ 1..n ], all)
    }
