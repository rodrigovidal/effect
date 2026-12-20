module Eff.Contract.StreamContractTests

open System
open Xunit
open FsCheck
open FsCheck.FSharp
open Eff.Contract.Probes
open Eff.Contract.StreamPrograms

let private spec o t = { Outcome = o; Timing = t }

/// Sources of two items whose second item is each kind of ending, at each kind of timing.
let private sources =
    [ for o in [ Succeed; Fail; Die ] do
          for t in [ Sync; Delay 2; Stubborn 3 ] -> Src [ spec Succeed Sync; spec o t ] ]

/// Longer sources, so a buffer can hold several items when the upstream ends.
let private longSources =
    [ for o in [ Succeed; Fail; Die ] do
          for t in [ Sync; Delay 2 ] -> Src [ spec Succeed Sync; spec Succeed Sync; spec Succeed Sync; spec o t ] ]

/// Sources that hang after their items: what still runs when the consumer stops must be cancelled.
let private hangingSources =
    [ Src [ spec Succeed Sync; spec Hang Sync ]; Src [ spec Succeed Sync; spec Succeed Sync; spec Hang (Delay 2) ] ]

let private consumers = [ ReadAll; StopAfter 1; DieAfter 1 ]
let private finalizers = [ for o in [ Succeed; Fail; Die ] -> spec o Sync ] @ [ spec Die (Stubborn 3) ]

let private matrix () : SProg list =
    [ for a in longSources @ hangingSources do
          for capacity in [ 1; 2; 3 ] do
              yield SBuffer(capacity, a)
              yield STake(2, SBuffer(capacity, a))

      for a in sources @ hangingSources do
          yield SFlatMapPar(2, Src [ spec Succeed Sync; spec Succeed Sync ], [ a; Src [ spec Succeed (Delay 2) ] ])
          yield SFlatMapPar(1, a, [ Src [ spec Succeed Sync ]; Src [ spec Fail (Delay 2) ] ])
          yield SDebounce(5, a)
          yield SRetry(1, a)
          yield SRepeat(1, a)

      for a in sources @ longSources @ hangingSources do
          for capacity in [ 1; 2 ] do
              yield SBroadcast(capacity, a)
              yield SBroadcastTake(capacity, 1, a)
              yield SPartition(capacity, a)

      for a in sources do
          for fin in finalizers do
              yield SBroadcast(1, SEnsuring(a, fin))
              yield SPartition(1, SEnsuring(a, fin))

      for a in longSources @ hangingSources do
          for size in [ 1; 3 ] do
              yield SGroupedWithin(size, 5, a)

      for a in hangingSources do
          yield SMapPar(2, a, [ spec Succeed Sync ])
          yield SMerge [ a; Src [ spec Succeed Sync ] ]
          yield SZip(a, Src [ spec Succeed Sync; spec Succeed Sync ])

      for a in sources do
          yield SBuffer(1, a)
          yield STake(1, a)
          yield SMapPar(2, a, [ spec Succeed Sync ])

          for item in [ spec Fail (Delay 2); spec Die (Stubborn 3) ] do
              yield SMapPar(2, Src [ spec Succeed Sync; spec Succeed Sync; spec Succeed Sync ], [ spec Succeed (Delay 2); item ])

          for fin in finalizers do
              yield SEnsuring(a, fin)
              yield SBuffer(1, SEnsuring(a, fin))

          for b in sources do
              yield SZip(a, b)
              yield SMerge [ a; b ]
              yield SCatchAll(a, b)
              // A typed error that comes after the consumer stopped (from a finalizer).
              yield SCatchAll(SEnsuring(a, spec Fail Sync), b)
              yield SConcat(a, b)
              yield SZip(SEnsuring(a, spec Die Sync), b)
              yield SMerge [ SEnsuring(a, spec Die Sync); b ] ]

let private runAll (cases: (SProg * Consumer * int option) list) =
    let failures =
        cases
        |> List.collect (fun (prog, consumer, cancel) ->
            violations prog consumer cancel
            |> List.map (fun v -> $"{prog} consumer={consumer} cancel={cancel}\n    {v}"))

    if not failures.IsEmpty then
        let shown = failures |> List.truncate 30
        failwith ($"{failures.Length} stream contract violation(s):\n" + String.Join("\n", shown))

[<Fact>]
let ``every stream operator keeps the contract with every consumer`` () =
    runAll [ for p in matrix () do
                 for c in consumers do
                     yield p, c, None
                     yield p, c, Some 0 ]

/// A failure on one side stops a side that would hang forever, so the run ends on its own.
[<Fact>]
let ``a failure stops the streams that hang`` () =
    let hangs = Src [ spec Succeed Sync; spec Hang Sync ]

    let failures =
        [ for o in [ Fail; Die ] do
              for t in [ Sync; Delay 2 ] do
                  let failing = Src [ spec Succeed Sync; spec o t ]

                  yield SZip(failing, hangs)
                  yield SZip(hangs, failing)
                  yield SMerge [ failing; hangs ]
                  yield SMerge [ hangs; failing ]
                  yield SMapPar(2, Src [ spec Succeed Sync; spec Succeed Sync ], [ spec Hang Sync; spec o t ])
                  yield SBuffer(1, SMerge [ hangs; failing ]) ]
        |> List.collect (fun prog ->
            violationsWithoutCancel prog ReadAll |> List.map (fun v -> $"{prog}\n    {v}"))

    if not failures.IsEmpty then
        failwith ($"{failures.Length} violation(s):\n" + String.Join("\n", failures |> List.truncate 20))

let private timingGen =
    Gen.frequency
        [ 3, Gen.constant Sync
          2, Gen.constant Yield
          2, Gen.choose (1, 10) |> Gen.map Delay
          1, Gen.choose (1, 10) |> Gen.map Stubborn ]

let private outcomeGen =
    Gen.frequency [ 8, Gen.constant Succeed; 2, Gen.constant Fail; 2, Gen.constant Die; 1, Gen.constant Hang ]

let private specGen =
    gen {
        let! o = outcomeGen
        let! t = timingGen
        return { Outcome = o; Timing = t }
    }

let private finalizerGen = specGen |> Gen.map (fun s -> if s.Outcome = Hang then { s with Outcome = Succeed } else s)

let private specsGen = gen {
    let! n = Gen.choose (1, 4)
    return! Gen.listOfLength n specGen
}

let rec private sprogGen (depth: int) : Gen<SProg> =
    if depth <= 0 then
        Gen.map Src specsGen
    else
        let sub = sprogGen (depth - 1)

        Gen.frequency
            [ 3, Gen.map Src specsGen
              2, Gen.map2 (fun p f -> SEnsuring(p, f)) sub finalizerGen
              2, Gen.map2 (fun n p -> SBuffer(n, p)) (Gen.choose (1, 3)) sub
              2, Gen.map2 (fun a b -> SZip(a, b)) sub sub
              2, gen {
                  let! n = Gen.choose (1, 3)
                  let! ps = Gen.listOfLength n sub
                  return SMerge ps
                 }
              2, gen {
                  let! n = Gen.choose (1, 3)
                  let! p = sub
                  let! items = specsGen
                  return SMapPar(n, p, items)
                 }
              1, Gen.map2 (fun a b -> SCatchAll(a, b)) sub sub
              1, Gen.map2 (fun k p -> STake(k, p)) (Gen.choose (1, 3)) sub
              1, Gen.map2 (fun a b -> SConcat(a, b)) sub sub
              2, gen {
                  let! n = Gen.choose (1, 3)
                  let! outer = sub
                  let! k = Gen.choose (1, 3)
                  let! inners = Gen.listOfLength k sub
                  return SFlatMapPar(n, outer, inners)
                 }
              1, Gen.map3 (fun size ms p -> SGroupedWithin(size, ms, p)) (Gen.choose (1, 3)) (Gen.choose (1, 10)) sub
              1, Gen.map2 (fun ms p -> SDebounce(ms, p)) (Gen.choose (1, 10)) sub
              1, Gen.map2 (fun n p -> SRetry(n, p)) (Gen.choose (0, 2)) sub
              1, Gen.map2 (fun n p -> SRepeat(n, p)) (Gen.choose (0, 2)) sub
              1, Gen.map2 (fun n p -> SBroadcast(n, p)) (Gen.choose (1, 3)) sub
              1, Gen.map3 (fun n k p -> SBroadcastTake(n, k, p)) (Gen.choose (1, 3)) (Gen.choose (1, 3)) sub
              1, Gen.map2 (fun n p -> SPartition(n, p)) (Gen.choose (1, 3)) sub ]

let rec private shrinkSProg (prog: SProg) : seq<SProg> =
    seq {
        match prog with
        | Src specs when specs.Length > 1 ->
            for i in 0 .. specs.Length - 1 do
                yield Src(specs |> List.removeAt i)
        | Src _ -> ()
        | SEnsuring(p, _)
        | SBuffer(_, p)
        | SMapPar(_, p, _)
        | STake(_, p)
        | SGroupedWithin(_, _, p)
        | SDebounce(_, p)
        | SRetry(_, p)
        | SRepeat(_, p)
        | SBroadcast(_, p)
        | SBroadcastTake(_, _, p)
        | SPartition(_, p) -> yield p
        | SFlatMapPar(_, p, ps) ->
            yield p
            yield! ps
        | SZip(a, b)
        | SCatchAll(a, b)
        | SConcat(a, b) ->
            yield a
            yield b
        | SMerge ps -> yield! ps
    }

let private consumerGen =
    Gen.frequency
        [ 3, Gen.constant ReadAll
          2, Gen.choose (1, 3) |> Gen.map StopAfter
          2, Gen.choose (1, 3) |> Gen.map DieAfter ]

let caseGen =
    gen {
        let! prog = Gen.sized (fun size -> sprogGen (min 3 (size / 25 + 1)))
        let! consumer = consumerGen
        let! cancel = Gen.frequency [ 4, Gen.constant None; 1, Gen.constant (Some 0); 1, Gen.choose (1, 20) |> Gen.map Some ]
        return prog, consumer, cancel
    }

let private caseArb =
    Arb.fromGenShrink (caseGen, fun (prog, consumer, cancel) -> shrinkSProg prog |> Seq.map (fun p -> p, consumer, cancel))

let private maxTest =
    match Environment.GetEnvironmentVariable "CONTRACT_MAX_TEST" with
    | null -> 200
    | s -> int s

[<Fact>]
let ``random nested streams keep the contract`` () =
    let property =
        Prop.forAll caseArb (fun (prog, consumer, cancel) ->
            match violations prog consumer cancel with
            | [] -> ()
            | found -> failwith (String.Join("\n", found)))

    Check.One(Config.QuickThrowOnFailure.WithMaxTest(maxTest), property)
