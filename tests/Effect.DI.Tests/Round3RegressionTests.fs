module Eff.Tests.Round3RegressionTests

open System
open System.Collections.Concurrent
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private counted (log: ConcurrentQueue<string>) (builds: int ref) (name: string) : Layer<unit, string, string> =
    Layer.scoped
        (Effect.fromTask (fun () ->
            let n = Interlocked.Increment(&builds.contents)
            Task.FromResult $"{name}#{n}"))
        (fun instance ->
            log.Enqueue $"release {instance}"
            task { () })

// README: "Mark it with Layer.fresh to get a new instance at every use."
[<Fact>]
let ``fresh of a mapError-wrapped layer gives a new instance at every use`` () =
    task {
        let log = ConcurrentQueue<string>()
        let builds = ref 0
        let db = counted log builds "db" |> Layer.mapError id |> Layer.fresh

        match! Layer.build (Layer.merge db db) with
        | Ok((a, b), release) ->
            do! release ()
            Assert.Equal(2, builds.Value)
            Assert.NotEqual<string>(a, b)
        | Error e -> failwith e
    }

// A user-written retry layer: the memo returns the first attempt's Error forever, and a
// dependency released by the failed attempt is handed out again.
let private retryLayer (attempts: int) (inner: Layer<'R, 'E, 'A>) : Layer<'R, 'E, 'A> =
    { Build = fun r ct ->
        task {
            let mutable result = Unchecked.defaultof<_>
            let mutable i = 0
            let mutable fin = false
            while not fin do
                let! res = inner.Build r ct
                result <- res
                i <- i + 1
                match res with
                | Ok _ -> fin <- true
                | Error _ when i >= attempts -> fin <- true
                | Error _ -> ()
            return result
        } }

[<Fact>]
let ``a user-written retry layer rebuilds a flaky layer within one build`` () =
    task {
        let log = ConcurrentQueue<string>()
        let builds = ref 0
        let db = counted log builds "db"
        let mutable flakyCalls = 0
        let flaky : Layer<string, string, string> =
            Layer.fromEffect (Effect.Effect(fun (dbName: string) _ ->
                let n = Interlocked.Increment(&flakyCalls)
                Task.FromResult(if n = 1 then Error "transient" else Ok $"repo({dbName})")))

        match! Layer.build (retryLayer 3 (db |> Layer.compose flaky)) with
        | Ok(_, release) ->
            do! release ()
            Assert.Equal(2, flakyCalls)
        | Error e -> failwithf "retry never re-ran the layer: %s (flaky calls = %d, log = %A)" e flakyCalls (List.ofSeq log)
    }

// Stack safety: a long chain of synchronously completing layers.
[<Fact>]
let ``a deep chain of maps builds without overflowing the stack`` () =
    task {
        let depth = match Environment.GetEnvironmentVariable "R3DEPTH" with null -> 2000 | s -> int s
        let baseLayer : Layer<unit, string, int> = Layer.fromEffect (Effect.succeed 0)
        let deep = List.fold (fun l _ -> Layer.map (fun x -> x + 1) l) baseLayer [ 1..depth ]
        let! r = Task.Run<Result<int * (unit -> Task<unit>), string>>(fun () -> Layer.build deep)
        match r with
        | Ok(n, _) -> Assert.Equal(depth, n)
        | Error e -> failwith e
    }

[<Fact>]
let ``a deep chain of composed scoped layers builds and releases without overflowing the stack`` () =
    task {
        let depth = 3000
        let released = ref 0
        let step : Layer<int, string, int> =
            Layer.scoped (Effect.Effect(fun (n: int) _ -> Task.FromResult(Ok(n + 1)))) (fun _ ->
                Interlocked.Increment(&released.contents) |> ignore
                Task.FromResult(()))
        let baseLayer : Layer<unit, string, int> = Layer.fromEffect (Effect.succeed 0)
        // A new step value at each level, so nothing is shared.
        let deep = List.fold (fun l _ -> Layer.compose (Layer.map id step) l) baseLayer [ 1..depth ]
        let! r = Task.Run<Result<int * (unit -> Task<unit>), string>>(fun () -> Layer.build deep)
        match r with
        | Ok(n, release) ->
            Assert.Equal(depth, n)
            do! Task.Run<unit>(fun () -> release ())
            Assert.Equal(depth, released.Value)
        | Error e -> failwith e
    }

[<Fact>]
let ``the build's memo map does not leak to code running after Layer.build`` () =
    task {
        let log = ConcurrentQueue<string>()
        let builds = ref 0
        let db =
            Layer.scoped
                (Effect.fromTask (fun () -> task {
                    do! Task.Yield()
                    let n = Interlocked.Increment(&builds.contents)
                    return $"db#{n}" }))
                (fun (i: string) -> log.Enqueue $"release {i}"; task { () })
        match! Layer.build db with
        | Ok(_, release) -> do! release ()
        | Error e -> failwith e
        // Direct Build call outside any build: must not see the finished build's memo map.
        match! (Layer.merge db db).Build () CancellationToken.None with
        | Ok((a, b), _) -> Assert.NotEqual<string>("db#1", a)
        | Error e -> failwith e
    }

[<Fact>]
let ``background work started during a build does not reuse the finished build's instances`` () =
    task {
        let log = ConcurrentQueue<string>()
        let builds = ref 0
        let db = counted log builds "db"
        let later = TaskCompletionSource<string>()
        let gate = TaskCompletionSource()
        let starter : Layer<string, string, unit> =
            Layer.fromEffect (Effect.Effect(fun _ _ ->
                Task.Run(fun () -> task {
                    do! gate.Task
                    match! (Layer.map id db).Build () CancellationToken.None with
                    | Ok(v, _) -> later.SetResult v
                    | Error e -> later.SetResult e } :> Task) |> ignore
                Task.FromResult(Ok ())))
        match! Layer.build (db |> Layer.compose starter) with
        | Ok(_, release) -> do! release ()
        | Error e -> failwith e
        gate.SetResult()
        let! v = later.Task
        Assert.Equal<string list>([ "release db#1" ], List.ofSeq log)
        Assert.NotEqual<string>("db#1", v)
    }
