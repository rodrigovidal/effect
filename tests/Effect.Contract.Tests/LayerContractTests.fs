/// The contract of layers, on random layer graphs with sharing, fresh, failures and cancellation:
///   * the build ends with what a sequential model of the build predicts;
///   * every resource acquired is released exactly once, in the reverse order of acquisition:
///     right away when the build fails or is cancelled, at release time when it succeeds.
module Eff.Contract.LayerContractTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open FsCheck
open FsCheck.FSharp
open Eff
open Eff.Contract.Probes

type LayerProg =
    /// A scoped layer. Leaves with the same key are the same layer value, so they are shared.
    | LLeaf of key: int
    | LMap of LayerProg
    | LMerge of LayerProg * LayerProg
    /// Builds the first, then the second on top of it.
    | LCompose of LayerProg * LayerProg
    | LFresh of LayerProg

type private Built =
    | Ok' of int
    | Failed of Expected: Observed

/// The layer value of each key, made once per run so that equal keys share.
type private Leaves(tracker: Tracker, specs: Map<int, Spec>) =
    let layers = Collections.Generic.Dictionary<int, Layer<unit, string, int>>()

    member _.Get(key: int) =
        match layers.TryGetValue key with
        | true, layer -> layer
        | false, _ ->
            let acquire =
                tracker.Probe(key, specs.[key]) |> Effect.tap (fun v -> tracker.Record $"acquire {v}")

            let layer =
                Layer.scoped acquire (fun v ->
                    tracker.Record $"release {v}"
                    Task.FromResult(()))

            layers.[key] <- layer
            layer

let rec private compile (leaves: Leaves) (prog: LayerProg) : Layer<unit, string, int> =
    match prog with
    | LLeaf key -> leaves.Get key
    | LMap p -> compile leaves p |> Layer.map id
    | LMerge(a, b) -> Layer.merge (compile leaves a) (compile leaves b) |> Layer.map (fun (x, y) -> x + y)
    | LCompose(a, b) -> Layer.compose (compile leaves b) (compile leaves a |> Layer.map ignore)
    | LFresh p -> Layer.fresh (compile leaves p)

/// The build, run sequentially: left before right, a layer already built in the same scope is
/// shared, and fresh starts a new scope.
let rec private model (specs: Map<int, Spec>) (scope: Set<int> ref) (prog: LayerProg) : Built =
    match prog with
    | LLeaf key ->
        if scope.Value.Contains key then
            Ok' key
        else
            match specs.[key].Outcome with
            | Succeed ->
                scope.Value <- scope.Value.Add key
                Ok' key
            | Fail -> Failed(TypedError(errorOf key))
            | Die -> Failed(Defect(Set.singleton key))
            | Hang -> failwith "layers never hang in these tests"
    | LMap p -> model specs scope p
    | LFresh p -> model specs (ref Set.empty) p
    | LMerge(a, b) ->
        match model specs scope a with
        | Ok' x ->
            match model specs scope b with
            | Ok' y -> Ok'(x + y)
            | failed -> failed
        | failed -> failed
    | LCompose(a, b) ->
        match model specs scope a with
        | Ok' _ -> model specs scope b
        | failed -> failed

let private check (specs: Map<int, Spec>) (prog: LayerProg) (cancelled: bool) : string list =
    let tracker = Tracker()
    let layer = compile (Leaves(tracker, specs)) prog
    use cts = new CancellationTokenSource()

    if cancelled then
        cts.Cancel()

    let outcome =
        task {
            try
                match! Layer.buildWithCancellation layer cts.Token with
                | Ok(v, release) ->
                    let acquiredBeforeRelease = tracker.Events |> List.filter (fun e -> e.StartsWith "release") |> List.length
                    do! release ()
                    return Choice1Of2(Value v, acquiredBeforeRelease)
                | Error e -> return Choice1Of2(TypedError e, 0)
            with ex ->
                return Choice2Of2(classify ex)
        }
        |> fun t -> t.WaitAsync(TimeSpan.FromSeconds 5.0).GetAwaiter().GetResult()

    let observed, releasedTooEarly =
        match outcome with
        | Choice1Of2(o, early) -> o, early
        | Choice2Of2 o -> o, 0

    let events = tracker.Events
    let acquired = events |> List.filter (fun e -> e.StartsWith "acquire") |> List.map (fun e -> e.Substring 8)
    let released = events |> List.filter (fun e -> e.StartsWith "release") |> List.map (fun e -> e.Substring 8)

    [ match observed, model specs (ref Set.empty) prog with
      | Value v, Ok' expected when v = expected -> ()
      | (TypedError _ | Defect _ as o), Failed expected when o = expected -> ()
      | Cancelled, _ when cancelled -> ()
      | o, expected -> yield $"build ended with {o}; the model expected {expected}"

      if releasedTooEarly > 0 then
          yield $"{releasedTooEarly} resource(s) released before release() was called"

      if released <> List.rev acquired then
          yield $"acquired {acquired} but released {released}: expected each released once, in reverse order"

      if tracker.Running <> 0 then
          yield $"{tracker.Running} probe(s) still running" ]

let private keys = [ 1..4 ]

let private specGen =
    gen {
        let! o = Gen.frequency [ 6, Gen.constant Succeed; 1, Gen.constant Fail; 1, Gen.constant Die ]
        let! t = Gen.frequency [ 2, Gen.constant Sync; 1, Gen.constant Yield; 1, Gen.constant (Delay 1) ]
        return { Outcome = o; Timing = t }
    }

let rec private layerGen (depth: int) : Gen<LayerProg> =
    let leaf = Gen.elements keys |> Gen.map LLeaf

    if depth <= 0 then
        leaf
    else
        let sub = layerGen (depth - 1)

        Gen.frequency
            [ 3, leaf
              1, Gen.map LMap sub
              3, Gen.map2 (fun a b -> LMerge(a, b)) sub sub
              3, Gen.map2 (fun a b -> LCompose(a, b)) sub sub
              1, Gen.map LFresh sub ]

let rec private shrinkLayer (prog: LayerProg) : seq<LayerProg> =
    seq {
        match prog with
        | LLeaf _ -> ()
        | LMap p
        | LFresh p -> yield p
        | LMerge(a, b)
        | LCompose(a, b) ->
            yield a
            yield b
    }

let private caseGen =
    gen {
        let! specs = Gen.listOfLength keys.Length specGen
        let! prog = Gen.sized (fun size -> layerGen (min 4 (size / 20 + 1)))
        let! cancelled = Gen.frequency [ 4, Gen.constant false; 1, Gen.constant true ]
        return List.zip keys specs |> Map.ofList, prog, cancelled
    }

[<Fact>]
let ``random layer graphs release every resource once, in reverse order`` () =
    let arb =
        Arb.fromGenShrink (caseGen, fun (specs, prog, cancelled) -> shrinkLayer prog |> Seq.map (fun p -> specs, p, cancelled))

    let property =
        Prop.forAll arb (fun (specs, prog, cancelled) ->
            match check specs prog cancelled with
            | [] -> ()
            | found -> failwith (String.Join("\n", found)))

    Check.One(Config.QuickThrowOnFailure.WithMaxTest(300), property)
