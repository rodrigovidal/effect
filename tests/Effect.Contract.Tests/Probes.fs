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
let observe (cancelAfterMs: int option) (limitMs: int) (eff: Effect<unit, string, int>) : Task<Observed> =
    task {
        use cts = new CancellationTokenSource()

        match cancelAfterMs with
        | Some 0 -> cts.Cancel()
        | Some ms -> cts.CancelAfter ms
        | None -> ()

        let started =
            try
                Choice1Of2(Effect.runWithCancellation () cts.Token eff)
            with ex ->
                Choice2Of2 ex

        match started with
        | Choice2Of2 ex -> return ThrewSynchronously ex
        | Choice1Of2 running ->
            let! winner = Task.WhenAny(running :> Task, Task.Delay limitMs)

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
