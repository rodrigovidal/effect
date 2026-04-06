module EffectFs.Tests.QueueTests

open System
open System.Threading.Tasks
open Xunit
open EffectFs

type QueueError = QueueFailed

[<Fact>]
let ``put and take work in order`` () =
    task {
        let program =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 10
                do! Queue.put 1 q
                do! Queue.put 2 q
                do! Queue.put 3 q
                let! a = Queue.take q
                let! b = Queue.take q
                let! c = Queue.take q
                return (a, b, c)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(1, 2, 3), result)
    }

[<Fact>]
let ``offer returns false when full`` () =
    task {
        let program =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 2
                let! a = Queue.offer 1 q
                let! b = Queue.offer 2 q
                let! c = Queue.offer 3 q
                return (a, b, c)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(true, true, false), result)
    }

[<Fact>]
let ``poll returns None when empty`` () =
    task {
        let program =
            effect {
                let! q = Queue.bounded<unit, QueueError, string> 10
                let! value = Queue.poll q
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok None, result)
    }

[<Fact>]
let ``poll returns Some when item available`` () =
    task {
        let program =
            effect {
                let! q = Queue.bounded<unit, QueueError, string> 10
                do! Queue.put "hello" q
                let! value = Queue.poll q
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(Some "hello"), result)
    }

[<Fact>]
let ``size reports correct count`` () =
    task {
        let program =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 10
                let! s0 = Queue.size q
                do! Queue.put 1 q
                do! Queue.put 2 q
                let! s2 = Queue.size q
                let! _ = Queue.take q
                let! s1 = Queue.size q
                return (s0, s2, s1)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(0, 2, 1), result)
    }

[<Fact>]
let ``isEmpty and isFull`` () =
    task {
        let program =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 2
                let! empty1 = Queue.isEmpty q
                let! full1 = Queue.isFull q
                do! Queue.put 1 q
                do! Queue.put 2 q
                let! empty2 = Queue.isEmpty q
                let! full2 = Queue.isFull q
                return (empty1, full1, empty2, full2)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(true, false, false, true), result)
    }

[<Fact>]
let ``take blocks until item available`` () =
    task {
        let program: Effect<unit, QueueError, int> =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 10

                let producer =
                    effect {
                        do! Effect.sleep 50
                        do! Queue.put 42 q
                    }

                let! fiber = EffectConcurrency.fork () producer
                let! value = Queue.take q
                let! _ = Fiber.join fiber
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok 42, result)
    }

[<Fact>]
let ``put blocks when full until space available`` () =
    task {
        let program: Effect<unit, QueueError, int> =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 1
                do! Queue.put 1 q

                let consumer =
                    effect {
                        do! Effect.sleep 50
                        let! _ = Queue.take q
                        return ()
                    }

                let! fiber = EffectConcurrency.fork () consumer
                do! Queue.put 2 q  // should block until consumer takes
                let! value = Queue.take q
                let! _ = Fiber.join fiber
                return value
            }

        let! result = Effect.run () program
        Assert.Equal(Ok 2, result)
    }

[<Fact>]
let ``unbounded queue does not block on put`` () =
    task {
        let program =
            effect {
                let! q = Queue.unbounded<unit, QueueError, int> ()

                for i in 1..100 do
                    do! Queue.put i q

                let! s = Queue.size q
                let! first = Queue.take q
                let! last =
                    effect {
                        let mutable v = 0
                        for _ in 2..100 do
                            let! x = Queue.take q
                            v <- x
                        return v
                    }
                return (s, first, last)
            }

        let! result = Effect.run () program
        Assert.Equal(Ok(100, 1, 100), result)
    }

[<Fact>]
let ``producer-consumer pattern`` () =
    task {
        let program: Effect<unit, QueueError, int list> =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 5
                let! results = Ref.make ([] : int list)

                let producer =
                    effect {
                        for i in 1..10 do
                            do! Queue.put i q
                    }

                let consumer =
                    effect {
                        for _ in 1..10 do
                            let! item = Queue.take q
                            do! Ref.update (fun lst -> lst @ [ item ]) results
                    }

                let! _ = EffectConcurrency.zipPar producer consumer
                let! collected = Ref.get results
                return collected
            }

        let! result = Effect.run () program

        match result with
        | Ok items ->
            Assert.Equal<int list>([ 1; 2; 3; 4; 5; 6; 7; 8; 9; 10 ], items)
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``queue remains consistent after cancellation during take`` () =
    task {
        // Set up queue with 2 items
        let! qResult =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 5
                do! Queue.put 1 q
                do! Queue.put 2 q
                return q
            }
            |> Effect.run ()

        let q = match qResult with Ok q -> q | Error _ -> failwith "setup failed"

        // Cancel a take mid-flight
        let cts = new System.Threading.CancellationTokenSource()
        cts.CancelAfter(10)

        let takeAndSleep: Effect<unit, QueueError, int> =
            effect {
                let! _ = Queue.take q
                do! Effect.sleep 1000
                return 0
            }

        try
            let! _ = Effect.runWithCancellation () cts.Token takeAndSleep
            ()
        with
        | :? System.OperationCanceledException -> ()
        | :? System.Threading.Tasks.TaskCanceledException -> ()

        // Queue should still be usable
        let! result =
            effect {
                do! Queue.put 3 q
                let! value = Queue.take q
                return value
            }
            |> Effect.run ()

        match result with
        | Ok v -> Assert.True(v = 2 || v = 3, $"Expected 2 or 3, got {v}")
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``queue implements IDisposable`` () =
    task {
        let program =
            effect {
                let! q = Queue.bounded<unit, QueueError, int> 5
                (q :> System.IDisposable).Dispose()
                return true
            }

        let! result = Effect.run () program
        Assert.Equal(Ok true, result)
    }
