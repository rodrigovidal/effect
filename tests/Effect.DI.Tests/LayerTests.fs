module EffectFs.Tests.LayerTests

open System.Threading.Tasks
open Xunit
open EffectFs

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
