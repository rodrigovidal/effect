open System
open System.Threading
open System.Threading.Tasks
open BenchmarkDotNet.Attributes
open BenchmarkDotNet.Running
open Eff

[<MemoryDiagnoser>]
[<SimpleJob(iterationCount = 20)>]
type EffectOverheadBenchmarks() =

    [<Benchmark(Baseline = true, Description = "Raw Task<Result>")>]
    member _.RawTaskResult() : Result<int, string> =
        (task {
            return (Ok 42: Result<int, string>)
        }).Result

    [<Benchmark(Description = "Effect.succeed |> run")>]
    member _.EffectSucceed() : Result<int, string> =
        (Effect.succeed 42
        |> Effect.run ()).Result

    [<Benchmark(Description = "Raw 10-step Task chain")>]
    member _.RawTaskChain() : Result<int, string> =
        task {
            let mutable x = 0
            x <- x + 1
            x <- x + 1
            x <- x + 1
            x <- x + 1
            x <- x + 1
            x <- x + 1
            x <- x + 1
            x <- x + 1
            x <- x + 1
            x <- x + 1
            return Ok x
        }
        |> fun t -> t.Result

    [<Benchmark(Description = "Effect CE 10-step bind chain")>]
    member _.EffectCEChain() : Result<int, string> =
        effect {
            let! a = Effect.succeed 1
            let! b = Effect.succeed (a + 1)
            let! c = Effect.succeed (b + 1)
            let! d = Effect.succeed (c + 1)
            let! e = Effect.succeed (d + 1)
            let! f = Effect.succeed (e + 1)
            let! g = Effect.succeed (f + 1)
            let! h = Effect.succeed (g + 1)
            let! i = Effect.succeed (h + 1)
            let! j = Effect.succeed (i + 1)
            return j
        }
        |> Effect.run ()
        |> fun t -> t.Result

    [<Benchmark(Description = "Effect CE for-loop 100x (trailing do!)")>]
    member _.EffectCEForLoop() : Result<unit, string> =
        effect {
            for i in 1..100 do
                do! Effect.ignore (Effect.succeed i)
        }
        |> Effect.run ()
        |> fun t -> t.Result

    [<Benchmark(Description = "Raw Task with env passing")>]
    member _.RawTaskWithEnv() : Result<int, string> =
        let env = "test-env"
        task {
            let x = env.Length
            return Ok x
        }
        |> fun t -> t.Result

    [<Benchmark(Description = "Effect with env access")>]
    member _.EffectWithEnv() : Result<int, string> =
        effect {
            let! env = Effect.env<string, string>
            return env.Length
        }
        |> Effect.run "test-env"
        |> fun t -> t.Result

[<MemoryDiagnoser>]
[<SimpleJob(iterationCount = 20)>]
type ConcurrencyBenchmarks() =

    [<Benchmark(Baseline = true, Description = "Raw lock + mutable")>]
    member _.RawLockMutable() : int =
        let lockObj = obj ()
        let mutable value = 0
        for _ in 1..100 do
            lock lockObj (fun () -> value <- value + 1)
        value

    [<Benchmark(Description = "Ref.update 100x")>]
    member _.RefUpdate() : Result<int, string> =
        let program: Effect<unit, string, int> =
            effect {
                let! r = Ref.make 0
                for _ in 1..100 do
                    do! Ref.update (fun x -> x + 1) r
                return! Ref.get r
            }
        (Effect.run () program).Result

    [<Benchmark(Description = "Raw Channel put/take 100x")>]
    member _.RawChannel() : int =
        let ch = Threading.Channels.Channel.CreateBounded<int>(10)
        task {
            for i in 1..100 do
                do! ch.Writer.WriteAsync(i)
                let! _ = ch.Reader.ReadAsync()
                ()
            return 100
        }
        |> fun t -> t.Result

    [<Benchmark(Description = "Queue put/take 100x")>]
    member _.QueuePutTake() : Result<int, string> =
        let program =
            effect {
                let! q = Queue.bounded<unit, string, int> 10
                for i in 1..100 do
                    do! Queue.put i q
                    let! _ = Queue.take q
                    ()
                return 100
            }
        Effect.run () program |> fun t -> t.Result

[<MemoryDiagnoser>]
[<SimpleJob(iterationCount = 20)>]
type ErrorHandlingBenchmarks() =

    [<Benchmark(Baseline = true, Description = "Raw try/catch")>]
    member _.RawTryCatch() : Result<int, string> =
        (task {
            try
                return (Ok 42: Result<int, string>)
            with ex ->
                return Error ex.Message
        }).Result

    [<Benchmark(Description = "Effect.catchAll")>]
    member _.EffectCatchAll() : Result<int, string> =
        (Effect.succeed 42
        |> Effect.catchAll (fun (_: string) -> Effect.succeed 0)
        |> Effect.run ()).Result

    [<Benchmark(Description = "Effect.map")>]
    member _.EffectMap() : Result<int, string> =
        (Effect.succeed 42
        |> Effect.map (fun x -> x * 2)
        |> Effect.run ()).Result

    [<Benchmark(Description = "Effect.flatMap")>]
    member _.EffectFlatMap() : Result<int, string> =
        (Effect.succeed 42
        |> Effect.flatMap (fun x -> Effect.succeed (x * 2))
        |> Effect.run ()).Result

[<MemoryDiagnoser>]
[<SimpleJob(iterationCount = 20)>]
type StreamBenchmarks() =

    let items = [ 1..1000 ]

    [<Benchmark(Baseline = true, Description = "Raw List map/filter/sum 1000")>]
    member _.RawList() : int =
        items |> List.map (fun x -> x * 2) |> List.filter (fun x -> x % 3 = 0) |> List.sum

    [<Benchmark(Description = "Stream map/filter/runFold 1000")>]
    member _.StreamPipeline() : Result<int, string> =
        (Stream.fromList items
         |> Stream.map (fun x -> x * 2)
         |> Stream.filter (fun x -> x % 3 = 0)
         |> Stream.runFold 0 (+)
         |> Effect.run ()).Result

    [<Benchmark(Description = "Stream mapEffect/runFold 1000")>]
    member _.StreamMapEffect() : Result<int, string> =
        (Stream.fromList items
         |> Stream.mapEffect (fun x -> Effect.succeed (x * 2))
         |> Stream.runFold 0 (+)
         |> Effect.run ()).Result

    [<Benchmark(Description = "Stream.mergeAll 4 x 250")>]
    member _.MergeAll() : Result<int, string> =
        (Stream.mergeAll [ for k in 0..3 -> Stream.fromList [ k * 250 .. k * 250 + 249 ] ]
         |> Stream.runFold 0 (+)
         |> Effect.run ()).Result

[<MemoryDiagnoser>]
[<SimpleJob(iterationCount = 20)>]
type FiberBenchmarks() =

    [<Benchmark(Baseline = true, Description = "Raw Task.Run + await 100x")>]
    member _.RawTaskRun() : int =
        (task {
            let mutable sum = 0

            for i in 1..100 do
                let! v = Task.Run(fun () -> i)
                sum <- sum + v

            return sum
        }).Result

    [<Benchmark(Description = "forkEffect + join 100x")>]
    member _.ForkJoin() : Result<int, string> =
        let program: Effect<unit, string, int> =
            effect {
                let mutable sum = 0

                for i in 1..100 do
                    let! fiber = EffectConcurrency.forkEffect (Effect.succeed i)
                    let! v = Fiber.join fiber
                    sum <- sum + v

                return sum
            }

        (Effect.run () program).Result

    [<Benchmark(Description = "zipPar 100x")>]
    member _.ZipPar() : Result<int, string> =
        let program: Effect<unit, string, int> =
            effect {
                let mutable sum = 0

                for i in 1..100 do
                    let! a, b = EffectConcurrency.zipPar (Effect.succeed i) (Effect.succeed 1)
                    sum <- sum + a + b

                return sum
            }

        (Effect.run () program).Result

    [<Benchmark(Description = "forEachPar 8 over 100")>]
    member _.ForEachPar() : Result<int, string> =
        (EffectConcurrency.forEachPar 8 [ 1..100 ] (fun i -> Effect.succeed (i * 2))
         |> Effect.map List.sum
         |> Effect.run ()).Result

    [<Benchmark(Description = "raceFirst of 3, 100x")>]
    member _.RaceFirst() : Result<int, string> =
        let program: Effect<unit, string, int> =
            effect {
                let mutable sum = 0

                for i in 1..100 do
                    let! v = EffectConcurrency.raceFirst [ Effect.succeed i; Effect.succeed 0; Effect.succeed 0 ]
                    sum <- sum + v

                return sum
            }

        (Effect.run () program).Result

/// The concurrent stream operators.
[<MemoryDiagnoser>]
[<SimpleJob(iterationCount = 20)>]
type NewStreamBenchmarks() =

    let items = [ 1..1000 ]

    [<Benchmark(Baseline = true, Description = "Stream map/runFold 1000")>]
    member _.Plain() : Result<int, string> =
        (Stream.fromList items |> Stream.map (fun x -> x * 2) |> Stream.runFold 0 (+) |> Effect.run ()).Result

    [<Benchmark(Description = "Stream.buffer 16, 1000")>]
    member _.Buffer() : Result<int, string> =
        (Stream.fromList items |> Stream.buffer 16 |> Stream.runFold 0 (+) |> Effect.run ()).Result

    [<Benchmark(Description = "Stream.mapEffectPar 4, 1000")>]
    member _.MapEffectPar() : Result<int, string> =
        (Stream.fromList items
         |> Stream.mapEffectPar 4 (fun x -> Effect.succeed (x * 2))
         |> Stream.runFold 0 (+)
         |> Effect.run ()).Result

    [<Benchmark(Description = "Stream.flatMapPar 4, 10 x 100")>]
    member _.FlatMapPar() : Result<int, string> =
        (Stream.range 0 10
         |> Stream.flatMapPar 4 (fun k -> Stream.range (k * 100) 100)
         |> Stream.runFold 0 (+)
         |> Effect.run ()).Result

    [<Benchmark(Description = "Stream.groupedWithin 50, 1000")>]
    member _.GroupedWithin() : Result<int, string> =
        (Stream.fromList items
         |> Stream.groupedWithin 50 (TimeSpan.FromSeconds 1.0)
         |> Stream.runFold 0 (fun acc g -> acc + List.sum g)
         |> Effect.run ()).Result

/// broadcast and partition, against a buffer that also runs its upstream on the thread pool.
[<MemoryDiagnoser>]
[<SimpleJob(iterationCount = 20)>]
type FanOutBenchmarks() =

    let items = [ 1..1000 ]

    [<Benchmark(Baseline = true, Description = "Stream.buffer 16, 1000")>]
    member _.Buffer() : Result<int, string> =
        (Stream.fromList items |> Stream.buffer 16 |> Stream.runFold 0 (+) |> Effect.run ()).Result

    [<Benchmark(Description = "Stream.broadcast 2 x 16, 1000, merged")>]
    member _.Broadcast() : Result<int, string> =
        (Effect.scoped (fun scope ->
            effect {
                let! branches = Stream.fromList items |> Stream.broadcast 2 16 scope
                return! Stream.mergeAll branches |> Stream.runFold 0 (+)
            })
         |> Effect.run ()).Result

    [<Benchmark(Description = "Stream.partition 16, 1000, merged")>]
    member _.Partition() : Result<int, string> =
        (Effect.scoped (fun scope ->
            effect {
                let! evens, odds = Stream.fromList items |> Stream.partition (fun x -> x % 2 = 0) 16 scope
                return! Stream.merge evens odds |> Stream.runFold 0 (+)
            })
         |> Effect.run ()).Result

[<EntryPoint>]
let main args =
    // Pass --filter '*Overhead*' (or any BenchmarkDotNet argument) to run a subset.
    BenchmarkSwitcher
        .FromTypes(
            [| typeof<EffectOverheadBenchmarks>
               typeof<ConcurrencyBenchmarks>
               typeof<ErrorHandlingBenchmarks>
               typeof<StreamBenchmarks>
               typeof<FiberBenchmarks>
               typeof<NewStreamBenchmarks>
               typeof<FanOutBenchmarks> |]
        )
        .Run(args)
    |> ignore

    0
