/// The contract suite's random programs (tests/Effect.Contract.Tests), run under Coyote: the
/// suite generates the scenarios, Coyote explores the thread interleavings of each one, and fires
/// every delay and cancellation at any point.
///
/// COYOTE_CONTRACT_CASES programs of each kind (default 100) are generated from
/// COYOTE_CONTRACT_SEED (default 1), and each is explored COYOTE_CONTRACT_ITERATIONS times
/// (default 50).
module Eff.Tests.Coyote.ContractTests

open System
open System.Threading.Tasks
open FsCheck
open FsCheck.FSharp
open Microsoft.Coyote.Specifications
open global.Xunit
open Eff.Tests.Coyote.Harness

let private envInt name fallback =
    match Environment.GetEnvironmentVariable name with
    | null | "" -> fallback
    | s -> int s

let private cases = envInt "COYOTE_CONTRACT_CASES" 100
let private seed = envInt "COYOTE_CONTRACT_SEED" 1
let private perCase = uint32 (envInt "COYOTE_CONTRACT_ITERATIONS" 50)

/// The same programs on every run for a given seed, at the sizes the suite uses.
let private sample (gen: Gen<'T>) : 'T list =
    [ for i in 0 .. cases - 1 -> (Gen.sampleWithSeed (Rnd(uint64 (seed * 100_000 + i))) (i * 100 / cases) 1 gen).[0] ]

/// Explores each case and fails with every one Coyote broke (the first 10).
let private exploreAll (describeCase: 'T -> string) (check: 'T -> Task<string list>) (all: 'T list) =
    Eff.Contract.Probes.underCoyote <- true

    let concurrent = ref 0
    let incomplete = ref 0
    let paths = ref 0
    let uncontrolled = Collections.Generic.HashSet<string>()

    let failures =
        all
        |> List.choose (fun case ->
            try
                let report =
                    exploreWithIterations perCase (fun () ->
                        task {
                            let! found = check case
                            Specification.Assert(found.IsEmpty, String.Join("\n", found))
                        })

                if report.MaxConcurrencyDegree >= 2 then concurrent.Value <- concurrent.Value + 1
                if report.GetVerdict().Status <> Microsoft.Coyote.SystematicTesting.ExplorationStatus.Complete then
                    incomplete.Value <- incomplete.Value + 1
                paths.Value <- paths.Value + report.NumOfExploredFairPaths
                uncontrolled.UnionWith report.UncontrolledInvocations
                None
            with ex ->
                Some $"{describeCase case}\n  {ex.Message}")

    match Environment.GetEnvironmentVariable "COYOTE_REPORT" with
    | null | "" -> ()
    | file ->
        let calls = String.Join(", ", uncontrolled)

        IO.File.AppendAllText(
            file,
            $"{all.Length} cases, {failures.Length} failed; of the others {concurrent.Value} had 2+ concurrent operations, {incomplete.Value} incomplete, {paths.Value} paths; uncontrolled: [{calls}]\n")

    if not failures.IsEmpty then
        failwith ($"{failures.Length} of {all.Length} program(s) broke the contract under Coyote:\n\n" + String.Join("\n\n", failures |> List.truncate 10))

[<Fact>]
let ``random nested programs keep the contract under Coyote`` () =
    sample Eff.Contract.EffectContractTests.caseGen
    |> exploreAll (fun (prog, cancel) -> $"{prog} [cancel: {cancel}]") (fun (prog, cancel) -> Eff.Contract.Programs.violationsAsync prog cancel)

[<Fact>]
let ``random nested streams keep the contract under Coyote`` () =
    sample Eff.Contract.StreamContractTests.caseGen
    |> exploreAll
        (fun (prog, consumer, cancel) -> $"{prog} consumer={consumer} cancel={cancel}")
        (fun (prog, consumer, cancel) -> Eff.Contract.StreamPrograms.violationsAsync prog consumer cancel)
