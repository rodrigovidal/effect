module Eff.Tests.Coyote.Harness

open System
open System.Threading.Tasks
open Microsoft.Coyote
open Microsoft.Coyote.SystematicTesting
open Xunit

let iterations =
    match Environment.GetEnvironmentVariable "COYOTE_ITERATIONS" with
    | null | "" -> 1000u
    | s -> uint32 s

/// What the exploration covered: its verdict and the calls Coyote could not control.
let describe (report: TestReport) =
    let uncontrolled = String.Join(", ", report.UncontrolledInvocations)
    let verdict = report.GetVerdict()
    let reasons = String.Join(", ", verdict.Reasons)
    $"verdict: {verdict.Status} [{reasons}]; paths: {report.NumOfExploredFairPaths}; max concurrency: {report.MaxConcurrencyDegree}; uncontrolled: [{uncontrolled}]"

/// Explores test under Coyote's scheduler and fails with the report if it finds a bug. Also
/// fails if Coyote never controlled two operations at once (the assemblies weren't rewritten)
/// or, when strict, if the exploration was
/// incomplete (it ran into code Coyote doesn't control, say): then a pass would mean little.
let exploreWithConfig (iterations: uint32) (requireConcurrency: bool) (strict: bool) (test: unit -> Task) =
    let config =
        Configuration.Create()
            .WithTestingIterations(iterations)
            .WithStrictExplorationEnabled(strict)

    let config =
        match Environment.GetEnvironmentVariable "COYOTE_DEADLOCK_TIMEOUT" with
        | null | "" -> config
        | ms -> config.WithDeadlockTimeout(uint32 ms)

    use engine = TestingEngine.Create(config, Func<Task>(fun () -> test ()))
    engine.Run()
    let report = engine.TestReport

    if report.NumOfFoundBugs > 0 then
        let bugs = String.Join("\n", report.BugReports)
        failwith $"Coyote found {report.NumOfFoundBugs} bug(s) ({describe report}):\n{bugs}"

    if requireConcurrency && report.MaxConcurrencyDegree < 2 then
        failwith $"Coyote never saw two operations to interleave (were the assemblies rewritten?): {describe report}"

    if strict && report.GetVerdict().Status <> ExplorationStatus.Complete then
        failwith $"incomplete exploration: {describe report}"

    report

/// See exploreWithConfig, with COYOTE_ITERATIONS iterations.
let exploreWith (requireConcurrency: bool) (strict: bool) (test: unit -> Task) =
    exploreWithConfig iterations requireConcurrency strict test

/// A generated case, not strict, which may have nothing to interleave, explored n times.
let exploreWithIterations (n: uint32) (test: unit -> Task) = exploreWithConfig n false false test

/// exploreWith, requiring Coyote to have seen two operations at once.
let explore (strict: bool) (test: unit -> Task) = exploreWith true strict test

/// exploreWith for a test with a single operation (a crash repro): nothing to interleave.
let exploreSingle (test: unit -> Task) = exploreWith false false test

/// Runs an effect on the current thread, under Coyote's control. Effect.run drops the caller's
/// SynchronizationContext, which is how Coyote controls the tasks, so tests call the effect
/// directly instead.
let runEffect (eff: Eff.Effect<unit, 'E, 'A>) : Task<Result<'A, 'E>> =
    let (Eff.Effect f) = eff
    f () Threading.CancellationToken.None

/// Runs an effect under Coyote's control, then waits until every fiber it forked has released its
/// token source. That release runs after the fiber ends, unobserved, and Coyote crashes the test
/// host if such a continuation is still pending when an exploration path ends.
let runEffectToQuiescence (eff: Eff.Effect<unit, 'E, 'A>) : Task<Result<'A, 'E>> =
    task {
        let! result = runEffect eff

        while Eff.LinkedSource.LiveCount > 0 do
            do! Task.Delay 1

        return result
    }

/// explore, not strict, that also appends what the exploration covered to the file named by
/// COYOTE_REPORT (when set), so a run shows which calls Coyote could not control.
let check (name: string) (test: unit -> Task) : unit =
    let report = explore false test

    match Environment.GetEnvironmentVariable "COYOTE_REPORT" with
    | null | "" -> ()
    | path -> IO.File.AppendAllText(path, $"{name}: {describe report}\n")
