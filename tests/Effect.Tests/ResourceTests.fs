module Eff.Tests.ResourceTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

type ResError =
    | AcquireFailed
    | UseFailed
    | ReleaseFailed

/// Records what happened to a resource, in order.
type private Log() =
    let entries = Collections.Concurrent.ConcurrentQueue<string>()
    member _.Add(entry: string) = entries.Enqueue entry
    member _.Entries = List.ofSeq entries

let private acquire (log: Log) (name: string) : Effect<unit, ResError, string> =
    Effect(fun () _ ->
        log.Add $"acquire {name}"
        Task.FromResult(Ok name))

let private release (log: Log) (name: string) : Effect<unit, ResError, unit> =
    Effect(fun () ct ->
        log.Add(if ct.IsCancellationRequested then $"release {name} (cancelled token)" else $"release {name}")
        Task.FromResult(Ok()))

[<Fact>]
let ``acquireUseRelease releases after a successful use`` () =
    task {
        let log = Log()

        let! result =
            Effect.acquireUseRelease (acquire log "db") (fun r -> Effect.succeed $"used {r}") (release log)
            |> Effect.run ()

        Assert.Equal(Ok "used db", result)
        Assert.Equal<string list>([ "acquire db"; "release db" ], log.Entries)
    }

[<Fact>]
let ``acquireUseRelease releases after a typed error and keeps the error`` () =
    task {
        let log = Log()

        let! result =
            Effect.acquireUseRelease (acquire log "db") (fun _ -> (Effect.fail UseFailed: Effect<unit, ResError, int>)) (release log)
            |> Effect.run ()

        Assert.Equal(Error UseFailed, result)
        Assert.Equal<string list>([ "acquire db"; "release db" ], log.Entries)
    }

[<Fact>]
let ``acquireUseRelease releases after a defect and rethrows it`` () =
    task {
        let log = Log()

        let program =
            Effect.acquireUseRelease
                (acquire log "db")
                (fun _ -> Effect.succeed 1 |> Effect.map (fun _ -> failwith "use blew up"))
                (release log)

        let! ex = Assert.ThrowsAsync<exn>(fun () -> Effect.run () program :> Task)

        Assert.Equal("use blew up", ex.Message)
        Assert.Equal<string list>([ "acquire db"; "release db" ], log.Entries)
    }

[<Fact>]
let ``acquireUseRelease releases on cancellation, with a token that is not cancelled`` () =
    task {
        let log = Log()
        use cts = new CancellationTokenSource()

        let program =
            Effect.acquireUseRelease (acquire log "db") (fun _ -> (Effect.sleep 5000: Effect<unit, ResError, unit>)) (release log)

        let running = Effect.runWithCancellation () cts.Token program
        do! Task.Delay 50
        cts.Cancel()

        let! _ = Assert.ThrowsAnyAsync<OperationCanceledException>(fun () -> running :> Task)
        Assert.Equal<string list>([ "acquire db"; "release db" ], log.Entries)
    }

[<Fact>]
let ``acquireUseRelease does not use or release when acquire fails`` () =
    task {
        let log = Log()
        let mutable used = false

        let! result =
            Effect.acquireUseRelease
                (Effect.fail AcquireFailed: Effect<unit, ResError, string>)
                (fun _ ->
                    used <- true
                    Effect.succeed 1)
                (release log)
            |> Effect.run ()

        Assert.Equal(Error AcquireFailed, result)
        Assert.False used
        Assert.Empty log.Entries
    }

[<Fact>]
let ``acquireUseRelease returns the release error when the use succeeded`` () =
    task {
        let! result =
            Effect.acquireUseRelease
                (Effect.succeed "db")
                (fun _ -> Effect.succeed 1)
                (fun _ -> Effect.fail ReleaseFailed)
            |> Effect.run ()

        Assert.Equal((Error ReleaseFailed: Result<int, ResError>), result)
    }

[<Fact>]
let ``acquireUseRelease keeps the use error over the release error`` () =
    task {
        let! result =
            Effect.acquireUseRelease
                (Effect.succeed "db")
                (fun _ -> (Effect.fail UseFailed: Effect<unit, ResError, int>))
                (fun _ -> Effect.fail ReleaseFailed)
            |> Effect.run ()

        Assert.Equal(Error UseFailed, result)
    }

[<Fact>]
let ``acquireUseRelease reports both exceptions when use and release both throw`` () =
    task {
        let program: Effect<unit, ResError, int> =
            Effect.acquireUseRelease
                (Effect.succeed "db")
                (fun _ -> Effect.succeed 1 |> Effect.map (fun _ -> failwith "use"))
                (fun _ -> Effect.succeed () |> Effect.map (fun () -> failwith "release"))

        let! ex = Assert.ThrowsAsync<AggregateException>(fun () -> Effect.run () program :> Task)

        Assert.Equal<string list>([ "use"; "release" ], [ for e in ex.InnerExceptions -> e.Message ])
    }

[<Fact>]
let ``nested resources are released in reverse order`` () =
    task {
        let log = Log()

        let program =
            Effect.acquireUseRelease (acquire log "outer") (fun _ ->
                Effect.acquireUseRelease (acquire log "inner") (fun _ -> Effect.succeed 42) (release log)) (release log)

        let! result = Effect.run () program

        Assert.Equal(Ok 42, result)
        Assert.Equal<string list>([ "acquire outer"; "acquire inner"; "release inner"; "release outer" ], log.Entries)
    }

[<Fact>]
let ``ensuring runs the finalizer after success, error and defect`` () =
    task {
        let mutable runs = 0
        let finalizer: Effect<unit, ResError, unit> = Effect.tryCatch (fun () -> runs <- runs + 1) (fun _ -> ReleaseFailed)

        let! ok = Effect.succeed 1 |> Effect.ensuring finalizer |> Effect.run ()
        let! err = (Effect.fail UseFailed: Effect<unit, ResError, int>) |> Effect.ensuring finalizer |> Effect.run ()

        let defect: Effect<unit, ResError, int> = Effect.succeed 1 |> Effect.map (fun _ -> failwith "boom")
        let! _ = Assert.ThrowsAsync<exn>(fun () -> defect |> Effect.ensuring finalizer |> Effect.run () :> Task)

        Assert.Equal(Ok 1, ok)
        Assert.Equal(Error UseFailed, err)
        Assert.Equal(3, runs)
    }
