/// Instrumented test effects ("probes") and the classification of how a run ended.
module Eff.Contract.Probes

open System
open System.Collections.Concurrent
open System.Threading
open System.Threading.Tasks
open Eff

/// The defect a probe dies with; it carries the probe's id so a defect can be traced back.
exception ProbeDefect of id: int

/// How a probe ends.
type Outcome =
    | Succeed
    | Fail
    | Die
    /// Waits until its token is cancelled.
    | Hang

/// When a probe ends.
type Timing =
    /// Completes (or throws) before returning: a Die probe throws synchronously, outside any Task.
    | Sync
    /// Completes after Task.Yield().
    | Yield
    /// Completes after a delay in milliseconds, honouring cancellation.
    | Delay of ms: int
    /// Completes after a delay in milliseconds, ignoring cancellation, as blocking or careless
    /// code does. (A Hang probe still ends only when cancelled.)
    | Stubborn of ms: int

type Spec = { Outcome: Outcome; Timing: Timing }

/// The typed error of probe id.
let errorOf (id: int) = $"e{id}"

/// Counts how many probes started and how many ended (their cleanup ran), and records the order
/// of named events (acquire/release) for resource checks.
/// Set by the Coyote tests (Effect.Coyote.Tests), where Coyote controls the scheduling: a run
/// keeps the caller's SynchronizationContext (Coyote controls tasks through it), cancels after a
/// Task.Delay (which Coyote controls and fires at any point) instead of a timer, and has no time
/// limit, since Coyote reports a run that never ends as a deadlock.
let mutable underCoyote = false

type Tracker() =
    let mutable started = 0
    let mutable ended = 0
    let events = ConcurrentQueue<string>()
    let startedIds = ConcurrentQueue<int>()
    let diedIds = ConcurrentQueue<int>()
    let failedIds = ConcurrentQueue<int>()

    member _.Started = Volatile.Read(&started)
    member _.Ended = Volatile.Read(&ended)
    member this.Running = this.Started - this.Ended
    member _.Events = List.ofSeq events
    member _.Record(event: string) = events.Enqueue event
    /// The ids of the probes that started, once per start.
    member _.StartedIds = List.ofSeq startedIds
    /// The ids of the probes that actually died (threw their defect).
    member _.DiedIds = Set.ofSeq diedIds
    /// The ids of the probes that actually failed (returned their typed error).
    member _.FailedIds = Set.ofSeq failedIds
    /// Records a defect thrown by something other than a probe (a consumer), under id.
    member _.RecordDeath(id: int) = diedIds.Enqueue id
    /// The semaphore every Guarded node of the program shares.
    member val Semaphore: Semaphore = Unchecked.defaultof<Semaphore> with get, set
    /// The permits that Guarded nodes whose program may hang can hold forever, together.
    member val HangingPermits = 0 with get, set
    /// For each fiber forked without being joined: a wait for its end.
    member val Forks = ConcurrentQueue<unit -> Task>() with get

    /// A probe with the given id: succeeds with id, fails with errorOf id, or dies with
    /// ProbeDefect id, after the given timing.
    member this.Probe(id: int, spec: Spec) : Effect<'R, string, int> =
        Effect(fun _ ct ->
            Interlocked.Increment(&started) |> ignore
            startedIds.Enqueue id

            match spec with
            | { Outcome = Die; Timing = Sync } ->
                Interlocked.Increment(&ended) |> ignore
                diedIds.Enqueue id
                raise (ProbeDefect id)
            | { Outcome = Succeed; Timing = Sync } ->
                Interlocked.Increment(&ended) |> ignore
                Task.FromResult(Ok id)
            | { Outcome = Fail; Timing = Sync } ->
                Interlocked.Increment(&ended) |> ignore
                failedIds.Enqueue id
                Task.FromResult(Error(errorOf id))
            | _ ->
                task {
                    try
                        match spec.Timing with
                        | Sync -> ()
                        | Yield -> do! Task.Yield()
                        | Delay ms -> do! Task.Delay(ms, ct)
                        | Stubborn ms -> do! Task.Delay(ms)

                        match spec.Outcome with
                        | Succeed -> return Ok id
                        | Fail ->
                            failedIds.Enqueue id
                            return Error(errorOf id)
                        | Die ->
                            diedIds.Enqueue id
                            return raise (ProbeDefect id)
                        | Hang ->
                            do! Task.Delay(Timeout.Infinite, ct)
                            return Ok id
                    finally
                        Interlocked.Increment(&ended) |> ignore
                })

    /// A probe that takes the next spec of specs at each run (the last one repeats), with ids
    /// firstId, firstId + 1, ...: for retry and repeat.
    member this.Sequence(firstId: int, specs: Spec list) : Effect<'R, string, int> =
        let runs = ref 0

        Effect(fun r ct ->
            let n = Interlocked.Increment(&runs.contents) - 1
            let spec = specs.[min n (specs.Length - 1)]
            let (Effect f) = this.Probe(firstId + min n (specs.Length - 1), spec)
            f r ct)

/// How a run ended, as seen from outside.
type Observed =
    | Value of int
    | TypedError of string
    /// One or more probe defects (several when an AggregateException holds them).
    | Defect of ids: Set<int>
    | Cancelled
    /// An exception that is neither a probe defect nor a cancellation: always a bug in a combinator.
    | Foreign of exn
    /// Effect.run threw instead of returning a Task: always a bug.
    | ThrewSynchronously of exn
    /// Did not finish in time.
    | DidNotFinish

/// Flattens AggregateExceptions.
let rec private leaves (ex: exn) : exn list =
    match ex with
    | :? AggregateException as ae -> ae.InnerExceptions |> List.ofSeq |> List.collect leaves
    | _ -> [ ex ]

let classify (ex: exn) : Observed =
    let all = leaves ex
    let defects = all |> List.choose (function ProbeDefect id -> Some id | _ -> None)
    let foreign = all |> List.tryFind (fun e -> not (e :? ProbeDefect) && not (e :? OperationCanceledException))

    match foreign with
    | Some e -> Foreign e
    | None when not defects.IsEmpty -> Defect(Set.ofList defects)
    | None -> Cancelled

/// Runs an effect, cancelling it after cancelAfterMs when given, and waits at most limitMs.
/// Runs eff, cancelled after cancelAfterMs when given (before it starts for 0), and returns how it
/// ended, or DidNotFinish if it hasn't ended after limitMs (no limit under Coyote).
let rec observe (cancelAfterMs: int option) (limitMs: int) (eff: Effect<unit, string, int>) : Task<Observed> =
    observeFull cancelAfterMs (fun () -> true) false limitMs eff

/// observe, where the cancellation after cancelAfterMs (above 0) happens only if cancelIf () is
/// still true then.
and observeWhen (cancelAfterMs: int option) (cancelIf: unit -> bool) (limitMs: int) (eff: Effect<unit, string, int>) : Task<Observed> =
    observeFull cancelAfterMs cancelIf false limitMs eff

/// observeWhen that also cancels the run's token once the run has ended, when cancelAtEnd: what
/// the run forked without joining must stop then.
and observeFull
    (cancelAfterMs: int option)
    (cancelIf: unit -> bool)
    (cancelAtEnd: bool)
    (limitMs: int)
    (eff: Effect<unit, string, int>)
    : Task<Observed> =
    task {
        use cts = new CancellationTokenSource()

        let canceller =
            match cancelAfterMs with
            | Some 0 ->
                cts.Cancel()
                Task.CompletedTask
            | Some ms ->
                Task.Run(fun () ->
                    task {
                        do! Task.Delay ms
                        if cancelIf () then cts.Cancel()
                    }
                    :> Task)
            | None -> Task.CompletedTask

        let started =
            try
                if underCoyote then
                    // Effect.run would drop Coyote's SynchronizationContext.
                    let (Effect f) = eff
                    Choice1Of2(try f () cts.Token with ex -> Task.FromException<Result<int, string>> ex)
                else
                    Choice1Of2(Effect.runWithCancellation () cts.Token eff)
            with ex ->
                Choice2Of2 ex

        let! observed =
            task {
                match started with
                | Choice2Of2 ex -> return ThrewSynchronously ex
                | Choice1Of2 running ->
                    let! winner =
                        if underCoyote then Task.FromResult(running :> Task)
                        else Task.WhenAny(running :> Task, Task.Delay limitMs)

                    if not (obj.ReferenceEquals(winner, running)) then
                        return DidNotFinish
                    else
                        try
                            match! running with
                            | Ok v -> return Value v
                            | Error e -> return TypedError e
                        with ex ->
                            return classify ex
            }

        if cancelAtEnd then
            cts.Cancel()

        // The canceller uses cts: it must be done before cts is disposed.
        do! canceller
        return observed
    }
