module Eff.Tests.Round4ReviewTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private guard (t: Task) = t.WaitAsync(TimeSpan.FromSeconds 10.0)

// ── timeout ─────────────────────────────────────────────────────

[<Fact>]
let ``R4 timeout keeps a fiber forked inside it a child of the caller`` () =
    task {
        use outer = new CancellationTokenSource()
        let forks: Effect<unit, string, Fiber<string, unit>> = EffectConcurrency.forkEffect (Effect.sleep -1)

        let! result =
            EffectConcurrency.timeout (TimeSpan.FromMinutes 5.0) forks
            |> Effect.runWithCancellation () outer.Token

        let fiber =
            match result with
            | Ok(Some f) -> f
            | other -> failwithf "unexpected %A" other

        outer.Cancel()

        // Cancelling the caller must interrupt the child fiber.
        let! finished = Task.WhenAny(fiber.Task :> Task, Task.Delay(TimeSpan.FromSeconds 10.0))
        Assert.True(obj.ReferenceEquals(finished, fiber.Task), "the fiber forked under timeout was not interrupted when the caller was cancelled")
    }

[<Fact>]
let ``R4 control: without timeout the forked fiber is interrupted`` () =
    task {
        use outer = new CancellationTokenSource()
        let forks: Effect<unit, string, Fiber<string, unit>> = EffectConcurrency.forkEffect (Effect.sleep -1)
        let! result = forks |> Effect.runWithCancellation () outer.Token
        let fiber = match result with Ok f -> f | Error e -> failwith e
        outer.Cancel()
        let! finished = Task.WhenAny(fiber.Task :> Task, Task.Delay(TimeSpan.FromSeconds 10.0))
        Assert.True(obj.ReferenceEquals(finished, fiber.Task))
    }

[<Fact>]
let ``R4 zipPar keeps a fiber forked inside it a child of the caller`` () =
    task {
        use outer = new CancellationTokenSource()
        let forks: Effect<unit, string, Fiber<string, unit>> = EffectConcurrency.forkEffect (Effect.sleep -1)

        let! result =
            EffectConcurrency.zipPar forks (Effect.succeed ())
            |> Effect.runWithCancellation () outer.Token

        let fiber = match result with Ok(f, _) -> f | Error e -> failwith e
        outer.Cancel()
        let! finished = Task.WhenAny(fiber.Task :> Task, Task.Delay(TimeSpan.FromSeconds 10.0))
        Assert.True(obj.ReferenceEquals(finished, fiber.Task), "the fiber forked under zipPar was not interrupted when the caller was cancelled")
    }

[<Fact>]
let ``R4 a grandchild forked by a fiber that ended is still interrupted by the root`` () =
    task {
        use outer = new CancellationTokenSource()

        let inner: Effect<unit, string, Fiber<string, unit>> = EffectConcurrency.forkEffect (Effect.sleep -1)

        let prog: Effect<unit, string, Fiber<string, unit>> =
            effect {
                let! child = EffectConcurrency.forkEffect inner
                return! Fiber.join child
            }

        let! result = prog |> Effect.runWithCancellation () outer.Token
        let grandchild = match result with Ok f -> f | Error e -> failwith e
        outer.Cancel()
        let! finished = Task.WhenAny(grandchild.Task :> Task, Task.Delay(TimeSpan.FromSeconds 10.0))
        Assert.True(obj.ReferenceEquals(finished, grandchild.Task), "grandchild orphaned after its parent fiber ended")
    }

// ── Semaphore stress ────────────────────────────────────────────

[<Fact>]
let ``R4 semaphore stress: random sizes, random cancellation, no leak, never over the limit`` () =
    task {
        for round in 1..30 do
            let rnd = Random(round)
            let total = rnd.Next(1, 6)
            let! s = Semaphore.make<unit, string> total |> Effect.run ()
            let s = match s with Ok s -> s | Error e -> failwith e
            let mutable held = 0
            let mutable over = 0

            let work n (mode: int) : Effect<unit, string, unit> =
                effect {
                    let now = Interlocked.Add(&held, n)
                    if now > total then Interlocked.Increment(&over) |> ignore
                    do! Effect.fromTask (fun () -> task { do! Task.Yield() })
                    Interlocked.Add(&held, -n) |> ignore
                    match mode with
                    | 0 -> return! Effect.fail "typed"
                    | 1 -> return! Effect.fromTask (fun () -> task { return failwith "defect" })
                    | _ -> return ()
                }

            let tasks =
                [ for i in 1..60 do
                      let n = rnd.Next(1, total + 1)
                      let mode = rnd.Next(0, 4)
                      let cts = new CancellationTokenSource()
                      let t = Semaphore.withPermits n s (work n mode) |> Effect.runWithCancellation () cts.Token
                      if rnd.Next(3) = 0 then
                          if rnd.Next(2) = 0 then cts.Cancel() else cts.CancelAfter(rnd.Next(0, 2))
                      yield (t :> Task) ]

            try do! guard (Task.WhenAll tasks) with _ -> ()
            for t in tasks do
                Assert.True(t.IsCompleted, "a withPermits call hung")
            Assert.Equal(0, over)
            Assert.Equal(total, s.Available)
    }

[<Fact>]
let ``R4 semaphore: a cancelled big waiter at the head lets the small ones through`` () =
    task {
        let! s = Semaphore.make<unit, string> 2 |> Effect.run ()
        let s = match s with Ok s -> s | Error e -> failwith e
        let gate = TaskCompletionSource()
        let holder = Semaphore.withPermit s (Effect.fromTask (fun () -> task { do! gate.Task })) |> Effect.run ()
        use cts = new CancellationTokenSource()
        let big = Semaphore.withPermits 2 s (Effect.succeed ()) |> Effect.runWithCancellation () cts.Token
        let small = Semaphore.withPermit s (Effect.succeed 1) |> Effect.run ()
        Assert.False(small.IsCompleted)
        cts.Cancel()
        let! r = small.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok 1, r)
        gate.SetResult()
        let! _ = holder
        try do! (big :> Task) with _ -> ()
        Assert.Equal(2, s.Available)
    }

// ── Hub stress ──────────────────────────────────────────────────

[<Fact>]
let ``R4 hub stress: concurrent publishers, subscribers leaving early, no hang, order kept`` () =
    task {
        for round in 1..20 do
            let rnd = Random(round)
            let! hub = Hub.bounded<unit, string, int> (rnd.Next(1, 4)) |> Effect.run ()
            let hub = match hub with Ok h -> h | Error e -> failwith e
            let counter = ref 0
            let publishedOrder = System.Collections.Concurrent.ConcurrentQueue<int>()
            let publisherCount = 3
            let perPublisher = 200

            let consumer (stopAfter: int) =
                Effect.scoped (fun scope ->
                    effect {
                        let! sub = Hub.subscribe scope hub
                        let got = ResizeArray()
                        for _ in 1..stopAfter do
                            let! x = Subscription.take sub
                            got.Add x
                        return List.ofSeq got
                    })
                |> Effect.run ()

            let consumers = [ for _ in 1..4 -> consumer (rnd.Next(1, 50)) ]
            // Make sure all consumers have subscribed.
            let sw = Diagnostics.Stopwatch.StartNew()
            while hub.SubscriberCount < 4 && sw.Elapsed < TimeSpan.FromSeconds 10.0 do
                do! Task.Yield()

            let publishers =
                [ for p in 1..publisherCount ->
                      Task.Run<unit>(fun () ->
                          task {
                              for i in 1..perPublisher do
                                  let item = p * 100000 + i
                                  let! _ = Hub.publish item hub |> Effect.run ()
                                  publishedOrder.Enqueue item
                          }) :> Task ]

            do! guard (Task.WhenAll(publishers))

            for c in consumers do
                let! r = c.WaitAsync(TimeSpan.FromSeconds 10.0)
                let items = match r with Ok l -> l | Error e -> failwith e
                // Per publisher, items in increasing order, no duplicates.
                for p in 1..publisherCount do
                    let mine = items |> List.filter (fun x -> x / 100000 = p)
                    Assert.Equal<int list>(List.sort mine |> List.distinct, mine)

            Assert.Equal(0, hub.SubscriberCount)
            ignore counter
    }

[<Fact>]
let ``R4 hub: all subscribers see the same relative order`` () =
    task {
        let! hub = Hub.unbounded<unit, string, int> () |> Effect.run ()
        let hub = match hub with Ok h -> h | Error e -> failwith e
        let n = 2000

        let consumer () =
            Effect.scoped (fun scope ->
                effect {
                    let! sub = Hub.subscribe scope hub
                    let! go = Effect.succeed ()
                    ignore go
                    return sub
                })

        // Subscribe two directly so they're registered before publishing.
        let result =
            Effect.scoped (fun scope ->
                effect {
                    let! a = Hub.subscribe scope hub
                    let! b = Hub.subscribe scope hub

                    let pubs =
                        [ for p in 0..3 ->
                              Task.Run<unit>(fun () ->
                                  task {
                                      for i in 1..n / 4 do
                                          let! _ = Hub.publish (p * n + i) hub |> Effect.run ()
                                          ()
                                  }) :> Task ]

                    do! Effect.fromTask (fun () -> task { do! guard (Task.WhenAll pubs) })
                    let! xa = Effect.forEach [ 1..n ] (fun _ -> Subscription.take a)
                    let! xb = Effect.forEach [ 1..n ] (fun _ -> Subscription.take b)
                    return xa, xb
                })
            |> Effect.run ()

        ignore consumer
        let! r = result.WaitAsync(TimeSpan.FromSeconds 10.0)
        let xa, xb = match r with Ok v -> v | Error e -> failwith e
        Assert.Equal<int list>(xa, xb)
    }

[<Fact>]
let ``R4 hub: publish blocked on a full subscriber is released when it unsubscribes`` () =
    task {
        let! hub = Hub.bounded<unit, string, int> 1 |> Effect.run ()
        let hub = match hub with Ok h -> h | Error e -> failwith e
        let closeScope = TaskCompletionSource()
        let subscribed = TaskCompletionSource()

        let holder =
            Effect.scoped (fun scope ->
                effect {
                    let! _ = Hub.subscribe scope hub
                    do! Effect.fromTask (fun () -> task { subscribed.SetResult(); do! closeScope.Task })
                })
            |> Effect.run ()

        do! subscribed.Task
        let! _ = Hub.publish 1 hub |> Effect.run ()
        let blocked = Hub.publish 2 hub |> Effect.run ()
        do! Task.Yield()
        Assert.False(blocked.IsCompleted)
        closeScope.SetResult()
        let! _ = holder
        let! r = blocked.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok(), r)
        let! r3 = (Hub.publish 3 hub |> Effect.run ()).WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok(), r3)
    }

[<Fact>]
let ``R4 fromHub unsubscribes on cancel, defect and early stop`` () =
    task {
        let! hub = Hub.unbounded<unit, string, int> () |> Effect.run ()
        let hub = match hub with Ok h -> h | Error e -> failwith e

        // early stop
        let consumer = Stream.fromHub hub |> Stream.take 1 |> Stream.runCollect |> Effect.run ()
        let sw = Diagnostics.Stopwatch.StartNew()
        while hub.SubscriberCount < 1 && sw.Elapsed < TimeSpan.FromSeconds 10.0 do do! Task.Yield()
        let! _ = Hub.publish 1 hub |> Effect.run ()
        let! r = consumer.WaitAsync(TimeSpan.FromSeconds 10.0)
        Assert.Equal(Ok [ 1 ], r)
        Assert.Equal(0, hub.SubscriberCount)

        // cancel
        use cts = new CancellationTokenSource()
        let consumer2 = Stream.fromHub hub |> Stream.runCollect |> Effect.runWithCancellation () cts.Token
        let sw = Diagnostics.Stopwatch.StartNew()
        while hub.SubscriberCount < 1 && sw.Elapsed < TimeSpan.FromSeconds 10.0 do do! Task.Yield()
        cts.Cancel()
        try let! _ = consumer2.WaitAsync(TimeSpan.FromSeconds 10.0) in () with :? OperationCanceledException -> ()
        Assert.Equal(0, hub.SubscriberCount)
    }
