module Eff.Tests.LayerTests

open System.Threading.Tasks
open Xunit
open Eff

type LayerError =
    | BuildFailed of string

type IDatabase =
    abstract Query: string -> Task<Result<string, LayerError>>

type ICache =
    abstract Get: string -> string option

type IAppServices =
    abstract Db: IDatabase
    abstract Cache: ICache

[<Fact>]
let ``fromEffect creates a layer without finalizer`` () =
    task {
        let layer =
            Effect.succeed "service"
            |> Layer.fromEffect

        let! result = Layer.build layer

        match result with
        | Ok(value, release) ->
            Assert.Equal("service", value)
            do! release ()
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``scoped layer runs release on teardown`` () =
    task {
        let mutable released = false

        let layer =
            Layer.scoped
                (Effect.succeed "resource")
                (fun _ ->
                    released <- true
                    task { () })

        let! result = Layer.build layer

        match result with
        | Ok(value, release) ->
            Assert.Equal("resource", value)
            Assert.False(released)
            do! release ()
            Assert.True(released)
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``compose chains two layers`` () =
    task {
        let mutable releaseOrder = []

        let layer1 =
            Layer.scoped
                (Effect.succeed 10)
                (fun _ ->
                    releaseOrder <- "first" :: releaseOrder
                    task { () })

        let layer2 =
            Layer.scoped
                (Effect(fun (n: int) _ ->
                    Task.FromResult(Ok(n * 2): Result<int, LayerError>)))
                (fun _ ->
                    releaseOrder <- "second" :: releaseOrder
                    task { () })

        let composed = layer1 |> Layer.compose layer2

        let! result = Layer.build composed

        match result with
        | Ok(value, release) ->
            Assert.Equal(20, value)
            do! release ()
            Assert.Equal<string list>([ "first"; "second" ], releaseOrder)
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``merge combines two layers into a tuple`` () =
    task {
        let dbLayer =
            Effect.succeed
                { new IDatabase with
                    member _.Query q =
                        Task.FromResult(Ok $"result:{q}": Result<string, LayerError>) }
            |> Layer.fromEffect

        let cacheLayer =
            Effect.succeed
                { new ICache with
                    member _.Get key = Some $"cached:{key}" }
            |> Layer.fromEffect

        let merged = Layer.merge dbLayer cacheLayer

        let! result = Layer.build merged

        match result with
        | Ok((db, cache), release) ->
            let! qResult = db.Query "test"
            Assert.Equal(Ok "result:test", qResult)
            Assert.Equal(Some "cached:foo", cache.Get "foo")
            do! release ()
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``merge releases in reverse order on success`` () =
    task {
        let mutable releaseOrder = []

        let layer1 =
            Layer.scoped
                (Effect.succeed "a")
                (fun _ ->
                    releaseOrder <- "first" :: releaseOrder
                    task { () })

        let layer2 =
            Layer.scoped
                (Effect.succeed "b")
                (fun _ ->
                    releaseOrder <- "second" :: releaseOrder
                    task { () })

        let merged = Layer.merge layer1 layer2

        let! result = Layer.build merged

        match result with
        | Ok(_, release) ->
            do! release ()
            Assert.Equal<string list>([ "first"; "second" ], releaseOrder)
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``buildAndRun provides layer to effect and cleans up`` () =
    task {
        let mutable released = false

        let layer =
            Layer.scoped
                (Effect.succeed "env-value")
                (fun _ ->
                    released <- true
                    task { () })

        let eff =
            Effect.env<string, LayerError>
            |> Effect.map (fun s -> s.ToUpper())

        let! result = Layer.buildAndRun layer eff

        Assert.Equal(Ok "ENV-VALUE", result)
        Assert.True(released)
    }

[<Fact>]
let ``layer map transforms the output`` () =
    task {
        let layer =
            Effect.succeed 5
            |> Layer.fromEffect
            |> Layer.map (fun n -> n * 3)

        let! result = Layer.build layer

        match result with
        | Ok(value, release) ->
            Assert.Equal(15, value)
            do! release ()
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``layer build failure releases previously acquired resources`` () =
    task {
        let mutable released = false

        let layer1 =
            Layer.scoped
                (Effect.succeed "ok")
                (fun _ ->
                    released <- true
                    task { () })

        let layer2: Layer<string, LayerError, int> =
            { Build = fun _ _ ->
                Task.FromResult(Error(BuildFailed "boom")) }

        let composed = layer1 |> Layer.compose layer2

        let! result = Layer.build composed

        match result with
        | Error(BuildFailed msg) ->
            Assert.Equal("boom", msg)
            Assert.True(released)
        | Ok _ -> failwith "Expected error"
    }

[<Fact>]
let ``scopedDisposable disposes resource`` () =
    task {
        let mutable disposed = false

        let disposable =
            { new System.IDisposable with
                member _.Dispose() = disposed <- true }

        let layer =
            Layer.scopedDisposable (Effect.succeed disposable)

        let! result = Layer.build layer

        match result with
        | Ok(resource, release) ->
            Assert.False(disposed)
            do! release ()
            Assert.True(disposed)
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``layer mapError transforms build error`` () =
    task {
        let layer: Layer<unit, LayerError, int> =
            { Build = fun _ _ ->
                Task.FromResult(Error(BuildFailed "oops")) }

        let mapped =
            layer |> Layer.mapError (fun (BuildFailed msg) -> $"wrapped: {msg}")

        let! result = mapped.Build () System.Threading.CancellationToken.None

        match result with
        | Error msg -> Assert.Equal("wrapped: oops", msg)
        | Ok _ -> failwith "Expected error"
    }

[<Fact>]
let ``buildAndRun releases on exception`` () =
    task {
        let mutable released = false

        let layer =
            Layer.scoped
                (Effect.succeed "env")
                (fun _ ->
                    released <- true
                    task { () })

        let failing: Effect<string, LayerError, int> =
            Effect(fun _ _ -> task {
                return failwith "kaboom"
            })

        let mutable threw = false
        try
            let! _ = Layer.buildAndRun layer failing
            ()
        with _ ->
            threw <- true

        Assert.True(threw)
        Assert.True(released)
    }

[<Fact>]
let ``buildAndRun releases on typed error`` () =
    task {
        let mutable released = false

        let layer =
            Layer.scoped
                (Effect.succeed "env")
                (fun _ ->
                    released <- true
                    task { () })

        let failing: Effect<string, LayerError, int> = Effect.fail (BuildFailed "nope")

        let! result = Layer.buildAndRun layer failing
        Assert.Equal(Error(BuildFailed "nope"), result)
        Assert.True(released)
    }

[<Fact>]
let ``fromEffect propagates error`` () =
    task {
        let layer = Layer.fromEffect (Effect.fail (BuildFailed "nope"))
        let! result = Layer.build layer

        match result with
        | Error(BuildFailed "nope") -> ()
        | other -> failwith $"Expected error, got {other}"
    }

[<Fact>]
let ``scoped propagates acquire error`` () =
    task {
        let layer =
            Layer.scoped
                (Effect.fail (BuildFailed "acquire-fail"))
                (fun (_: string) -> task { () })

        let! result = Layer.build layer

        match result with
        | Error(BuildFailed "acquire-fail") -> ()
        | other -> failwith $"Expected error, got {other}"
    }

[<Fact>]
let ``scopedDisposable propagates acquire error`` () =
    task {
        let layer: Layer<unit, LayerError, System.IDisposable> =
            Layer.scopedDisposable (Effect.fail (BuildFailed "disp-fail"))

        let! result = layer.Build () System.Threading.CancellationToken.None

        match result with
        | Error(BuildFailed "disp-fail") -> ()
        | other -> failwith $"Expected error, got {other}"
    }

[<Fact>]
let ``map propagates build error`` () =
    task {
        let layer =
            Layer.fromEffect (Effect.fail (BuildFailed "base-fail"))
            |> Layer.map (fun (x: int) -> x * 2)

        let! result = Layer.build layer

        match result with
        | Error(BuildFailed "base-fail") -> ()
        | other -> failwith $"Expected error, got {other}"
    }

[<Fact>]
let ``mapError passes through success`` () =
    task {
        let layer =
            Layer.fromEffect (Effect.succeed 42)
            |> Layer.mapError (fun (e: LayerError) -> $"wrapped: {e}")

        let! result = layer.Build () System.Threading.CancellationToken.None

        match result with
        | Ok(value, release) ->
            Assert.Equal(42, value)
            do! release ()
        | Error e -> failwith $"Expected Ok, got Error: {e}"
    }

[<Fact>]
let ``compose fails on first layer error`` () =
    task {
        let layer1: Layer<unit, LayerError, int> =
            { Build = fun _ _ ->
                Task.FromResult(Error(BuildFailed "first-fail")) }

        let layer2: Layer<int, LayerError, string> =
            Layer.fromEffect (Effect(fun (n: int) _ ->
                Task.FromResult(Ok $"got-{n}": Result<string, LayerError>)))

        let composed = layer1 |> Layer.compose layer2
        let! result = Layer.build composed

        match result with
        | Error(BuildFailed "first-fail") -> ()
        | other -> failwith $"Expected error, got {other}"
    }

[<Fact>]
let ``merge releases first when second fails`` () =
    task {
        let mutable released = false

        let layer1 =
            Layer.scoped
                (Effect.succeed "a")
                (fun _ ->
                    released <- true
                    task { () })

        let layer2: Layer<unit, LayerError, string> =
            { Build = fun _ _ ->
                Task.FromResult(Error(BuildFailed "second-fail")) }

        let merged = Layer.merge layer1 layer2
        let! result = Layer.build merged

        match result with
        | Error(BuildFailed "second-fail") ->
            Assert.True(released)
        | other -> failwith $"Expected error, got {other}"
    }

[<Fact>]
let ``buildAndRun with layer build error`` () =
    task {
        let layer: Layer<unit, LayerError, string> =
            { Build = fun _ _ ->
                Task.FromResult(Error(BuildFailed "build-fail")) }

        let eff: Effect<string, LayerError, int> = Effect.succeed 42

        let! result = Layer.buildAndRun layer eff
        Assert.Equal(Error(BuildFailed "build-fail"), result)
    }

// ---------------------------------------------------------------------------
// Release safety: defects during build or release must not leak resources
// ---------------------------------------------------------------------------

/// A layer that records its release in log.
let private tracked (log: System.Collections.Concurrent.ConcurrentQueue<string>) (name: string) : Layer<unit, LayerError, string> =
    Layer.scoped (Effect.succeed name) (fun n ->
        log.Enqueue $"release {n}"
        task { () })

/// A layer whose build throws instead of returning a typed error.
let private throwingBuild<'RIn> : Layer<'RIn, LayerError, string> =
    { Build = fun _ _ -> task { return failwith "build blew up" } }

/// A layer whose release throws.
let private throwingRelease (log: System.Collections.Concurrent.ConcurrentQueue<string>) (name: string) : Layer<unit, LayerError, string> =
    Layer.scoped (Effect.succeed name) (fun n ->
        log.Enqueue $"release {n}"
        task { return failwith $"release {n} blew up" })

[<Fact>]
let ``compose releases the first layer when the second one throws while building`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let layer = tracked log "first" |> Layer.compose throwingBuild

        let! ex = Assert.ThrowsAsync<exn>(fun () -> Layer.build layer :> Task)

        Assert.Equal("build blew up", ex.Message)
        Assert.Equal<string list>([ "release first" ], List.ofSeq log)
    }

[<Fact>]
let ``merge releases the first layer when the second one throws while building`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let layer = Layer.merge (tracked log "first") throwingBuild

        let! ex = Assert.ThrowsAsync<exn>(fun () -> Layer.build layer :> Task)

        Assert.Equal("build blew up", ex.Message)
        Assert.Equal<string list>([ "release first" ], List.ofSeq log)
    }

[<Fact>]
let ``merged release keeps releasing when one release throws`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let! built = Layer.build (Layer.merge (tracked log "first") (throwingRelease log "second"))

        let release = match built with Ok(_, release) -> release | Error e -> failwithf "%A" e
        let! ex = Assert.ThrowsAsync<exn>(fun () -> release ())

        Assert.Equal("release second blew up", ex.Message)
        Assert.Equal<string list>([ "release second"; "release first" ], List.ofSeq log)
    }

[<Fact>]
let ``composed release reports every failing release`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let first = throwingRelease log "first"
        let second: Layer<string, LayerError, string> = Layer.scoped (Effect.succeed "second") (fun _ -> task { return failwith "release second blew up" })

        let! built = Layer.build (first |> Layer.compose second)
        let release = match built with Ok(_, release) -> release | Error e -> failwithf "%A" e

        let! ex = Assert.ThrowsAsync<System.AggregateException>(fun () -> release ())

        Assert.Equal<string list>(
            [ "release second blew up"; "release first blew up" ],
            [ for e in ex.InnerExceptions -> e.Message ])
    }

[<Fact>]
let ``buildAndRun propagates the original exception, not an AggregateException`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let failing: Effect<string, LayerError, int> = Effect(fun _ _ -> task { return invalidOp "kaboom" })

        let! ex = Assert.ThrowsAsync<System.InvalidOperationException>(fun () -> Layer.buildAndRun (tracked log "env") failing :> Task)

        Assert.Equal("kaboom", ex.Message)
        Assert.Equal<string list>([ "release env" ], List.ofSeq log)
    }

[<Fact>]
let ``buildAndRun propagates a release failure after a successful run`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()

        let! ex =
            Assert.ThrowsAsync<exn>(fun () ->
                Layer.buildAndRun (throwingRelease log "env") (Effect.succeed 1: Effect<string, LayerError, int>) :> Task)

        Assert.Equal("release env blew up", ex.Message)
    }

[<Fact>]
let ``buildAndRunWithCancellation cancels the effect and still releases the layer`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        use cts = new System.Threading.CancellationTokenSource()

        let running =
            Layer.buildAndRunWithCancellation (tracked log "env") cts.Token (Effect.sleep 5000: Effect<string, LayerError, unit>)

        do! Task.Delay 50
        cts.Cancel()

        let! _ = Assert.ThrowsAnyAsync<System.OperationCanceledException>(fun () -> running :> Task)
        Assert.Equal<string list>([ "release env" ], List.ofSeq log)
    }

[<Fact>]
let ``map releases the layer when the mapping function throws`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let layer = tracked log "env" |> Layer.map (fun (_: string) -> (failwith "map blew up": int))

        let! ex = Assert.ThrowsAsync<exn>(fun () -> Layer.build layer :> Task)

        Assert.Equal("map blew up", ex.Message)
        Assert.Equal<string list>([ "release env" ], List.ofSeq log)
    }

// ---------------------------------------------------------------------------
// Memoization: a layer shared within one build is built and released once
// ---------------------------------------------------------------------------

/// A layer that counts its builds and logs its releases; each build gets a new instance id.
let private counted (log: System.Collections.Concurrent.ConcurrentQueue<string>) (builds: int ref) (name: string) : Layer<unit, LayerError, string> =
    Layer.scoped
        (Effect.fromTask (fun () ->
            let n = System.Threading.Interlocked.Increment(&builds.contents)
            Task.FromResult $"{name}#{n}"))
        (fun instance ->
            log.Enqueue $"release {instance}"
            task { () })

[<Fact>]
let ``a layer used twice in one build is built once and shared`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let builds = ref 0
        let db = counted log builds "db"

        let! built = Layer.build (Layer.merge db db)

        match built with
        | Ok((a, b), release) ->
            Assert.Equal("db#1", a)
            Assert.Equal("db#1", b)
            Assert.Equal(1, builds.Value)
            do! release ()
            Assert.Equal<string list>([ "release db#1" ], List.ofSeq log)
        | Error e -> failwithf "%A" e
    }

[<Fact>]
let ``a shared dependency in a diamond is built once and released after its users`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let builds = ref 0
        let db = counted log builds "db"

        let repo name =
            Layer.scoped (Effect.env<string, LayerError> |> Effect.map (fun dbName -> $"{name}({dbName})")) (fun r ->
                log.Enqueue $"release {r}"
                task { () })

        let app = Layer.merge (db |> Layer.compose (repo "users")) (db |> Layer.compose (repo "orders"))

        let! built = Layer.build app

        match built with
        | Ok((users, orders), release) ->
            Assert.Equal("users(db#1)", users)
            Assert.Equal("orders(db#1)", orders)
            Assert.Equal(1, builds.Value)
            do! release ()
            Assert.Equal<string list>(
                [ "release orders(db#1)"; "release users(db#1)"; "release db#1" ],
                List.ofSeq log)
        | Error e -> failwithf "%A" e
    }

[<Fact>]
let ``separate builds of the same layer build it again`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let builds = ref 0
        let db = counted log builds "db"

        let! first = Layer.build db
        let! second = Layer.build db

        Assert.Equal(2, builds.Value)

        match first, second with
        | Ok(a, _), Ok(b, _) -> Assert.NotEqual<string>(a, b)
        | _ -> failwith "expected two successful builds"
    }

[<Fact>]
let ``a fresh layer is built again at every use`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let builds = ref 0
        let db = counted log builds "db" |> Layer.fresh

        let! built = Layer.build (Layer.merge db db)

        match built with
        | Ok((a, b), release) ->
            Assert.Equal(2, builds.Value)
            Assert.NotEqual<string>(a, b)
            do! release ()
            Assert.Equal(2, log.Count)
        | Error e -> failwithf "%A" e
    }

[<Fact>]
let ``buildAndRun shares a layer used twice`` () =
    task {
        let log = System.Collections.Concurrent.ConcurrentQueue<string>()
        let builds = ref 0
        let db = counted log builds "db"

        let! result =
            Layer.buildAndRun (Layer.merge db db) (Effect.env<string * string, LayerError> |> Effect.map (fun (a, b) -> a = b))

        Assert.Equal(Ok true, result)
        Assert.Equal(1, builds.Value)
        Assert.Equal<string list>([ "release db#1" ], List.ofSeq log)
    }
