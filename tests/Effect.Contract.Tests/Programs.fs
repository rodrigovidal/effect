/// Programs built from the library's combinators over probes, a model of what each program may
/// end with, and the contract every run must satisfy.
module Eff.Contract.Programs

open System
open System.Threading.Tasks
open Eff
open Eff.Contract.Probes

type Prog =
    | Leaf of Spec
    | Map of Prog
    /// Effect.fold: a value v becomes v + 1000, a typed error 0.
    | Fold of Prog
    | FlatMap of Prog * Prog
    | CatchAll of Prog * handler: Prog
    | OrElse of Prog * fallback: Prog
    /// The finalizer never hangs: it runs with a token that is never cancelled.
    | Ensuring of Prog * finalizer: Spec
    | AcquireUseRelease of acquire: Spec * useIt: Prog * release: Spec
    /// Effect.scoped with Scope.acquireRelease: the same contract as AcquireUseRelease.
    | Scoped of acquire: Spec * useIt: Prog * release: Spec
    /// Semaphore.withPermit on a semaphore of its own: the same contract as the program, except
    /// that an already-cancelled one never starts.
    | Permit of Prog
    | Retry of times: int * attempts: Spec list
    | Repeat of times: int * runs: Spec list
    | ZipPar of Prog * Prog
    | RaceAll of Prog list
    | RaceFirst of Prog list
    | Timeout of ms: int * Prog
    | Supervised of children: Prog list * parent: Prog
    | ForEachPar of maxParallel: int * Prog list
    /// Stream.mapEffectPar over the programs: the same contract as ForEachPar.
    | MapEffectPar of maxParallel: int * Prog list
    | MergeAll of Prog list
    /// Semaphore.withPermits n on the semaphore shared by every Guarded node of the program (2
    /// permits), so they contend: their waiters are cancelled by timeouts, races and failures.
    /// Never nested, which would deadlock.
    | Guarded of permits: int * Prog
    /// Forks the first program as a child fiber, runs the second, then interrupts the fiber
    /// (Fiber.interrupt in an ensuring): the same contract as the second program, and the fiber
    /// has stopped when it ends.
    | ForkInterrupt of forked: Prog * Prog
    /// Forks the program as a child fiber and returns 0 at once, without joining it. Once the run
    /// has ended, its token is cancelled, and every fiber forked under it, however deep, must stop.
    | Forked of Prog

/// What a program may end with, according to the library's documented semantics.
type Expected =
    | V of int
    | E of string
    | D of Set<int>
    /// May not end until cancelled.
    | H
    /// Ends with OperationCanceledException.
    | X

type Model =
    { /// The possible outcomes when nobody cancels the program from outside.
      Outcomes: Set<Expected>
      /// Defects the program may end with when it is cancelled (by its caller or by a combinator
      /// it runs under): a finalizer that dies during cleanup.
      OnCancel: Set<Expected>
      /// The possible outcomes when the token is already cancelled when the program starts.
      PreCancelled: Set<Expected>
      /// Every probe id that may die, anywhere in the program.
      DieIds: Set<int> }

let private isFailure = function E _ | D _ -> true | _ -> false
let private failures (s: Set<Expected>) = s |> Set.filter isFailure
let private values (s: Set<Expected>) = s |> Seq.choose (function V v -> Some v | _ -> None) |> List.ofSeq
let private hasH (s: Set<Expected>) = s.Contains H
let private hasE (s: Set<Expected>) = s |> Set.exists (function E _ -> true | _ -> false)
let private defectsOf (s: Set<Expected>) = s |> Set.filter (function D _ -> true | _ -> false)

let private leafExpected (id: int) (spec: Spec) =
    match spec.Outcome with
    | Succeed -> V id
    | Fail -> E(errorOf id)
    | Die -> D(Set.singleton id)
    | Hang -> H

/// What a probe ends with when its token is already cancelled: synchronous and yielding probes
/// don't look at the token, waiting ones end with cancellation.
let private leafPreCancelled (id: int) (spec: Spec) =
    match spec.Timing, spec.Outcome with
    | _, Hang
    | Delay _, _ -> X
    | (Sync | Yield | Stubborn _), _ -> leafExpected id spec

/// Sums of one value from each set: what a combinator adding its members' values may return.
let private sums (valueSets: int list list) : int list =
    valueSets
    |> List.fold (fun acc vs -> [ for a in acc do for v in vs -> a + v ] |> List.distinct) [ 0 ]

/// Every node of prog, prog included.
let rec private nodes (prog: Prog) : Prog list =
    prog
    :: (match prog with
        | Leaf _
        | Retry _
        | Repeat _ -> []
        | Map p
        | Fold p
        | Ensuring(p, _)
        | AcquireUseRelease(_, p, _)
        | Scoped(_, p, _)
        | Permit p
        | Timeout(_, p)
        | Guarded(_, p)
        | Forked p -> nodes p
        | FlatMap(a, b)
        | CatchAll(a, b)
        | OrElse(a, b)
        | ZipPar(a, b)
        | ForkInterrupt(a, b) -> nodes a @ nodes b
        | RaceAll ps
        | RaceFirst ps
        | ForEachPar(_, ps)
        | MapEffectPar(_, ps)
        | MergeAll ps -> ps |> List.collect nodes
        | Supervised(cs, p) -> (cs |> List.collect nodes) @ nodes p)

let private mayHang (prog: Prog) =
    nodes prog
    |> List.exists (function
        | Leaf s -> s.Outcome = Hang
        | Retry(_, specs)
        | Repeat(_, specs) -> specs |> List.exists (fun s -> s.Outcome = Hang)
        | _ -> false)

/// Builds the effect for prog, using tracker for the probes, and its model. Probe ids come from
/// nextId, in the order the program is written.
let rec compile (tracker: Tracker) (nextId: int ref) (prog: Prog) : Effect<unit, string, int> * Model =
    let fresh () =
        nextId.Value <- nextId.Value + 1
        nextId.Value

    let leaf (spec: Spec) =
        let id = fresh ()
        tracker.Probe(id, spec), id

    match prog with
    | Leaf spec ->
        let eff, id = leaf spec

        eff,
        { Outcomes = Set.singleton (leafExpected id spec)
          PreCancelled = Set.singleton (leafPreCancelled id spec)
          OnCancel = Set.empty
          DieIds = (if spec.Outcome = Die then Set.singleton id else Set.empty) }

    | Map p ->
        let eff, m = compile tracker nextId p
        let shift = Set.map (function V v -> V(v + 1) | o -> o)
        Effect.map (fun v -> v + 1) eff, { m with Outcomes = shift m.Outcomes; PreCancelled = shift m.PreCancelled }

    | Fold p ->
        let eff, m = compile tracker nextId p
        let handle = Set.map (function V v -> V(v + 1000) | E _ -> V 0 | o -> o)

        Effect.fold (fun _ -> 0) (fun v -> v + 1000) eff,
        { m with Outcomes = handle m.Outcomes; PreCancelled = handle m.PreCancelled }

    | FlatMap(p, q) ->
        let effP, mp = compile tracker nextId p
        let effQ, mq = compile tracker nextId q
        let andThen (first: Set<Expected>) (second: Set<Expected>) =
            first |> Set.toList |> List.map (function V _ -> second | o -> Set.singleton o) |> Set.unionMany

        Effect.flatMap (fun _ -> effQ) effP,
        { Outcomes = andThen mp.Outcomes mq.Outcomes
          PreCancelled = andThen mp.PreCancelled mq.PreCancelled
          OnCancel = mp.OnCancel + mq.OnCancel
          DieIds = mp.DieIds + mq.DieIds }

    | CatchAll(p, h)
    | OrElse(p, h) ->
        let effP, mp = compile tracker nextId p
        let effH, mh = compile tracker nextId h
        let recover (first: Set<Expected>) (handler: Set<Expected>) =
            first |> Set.toList |> List.map (function E _ -> handler | o -> Set.singleton o) |> Set.unionMany

        let eff =
            match prog with
            | CatchAll _ -> Effect.catchAll (fun _ -> effH) effP
            | _ -> Effect.orElse effH effP

        eff,
        { Outcomes = recover mp.Outcomes mh.Outcomes
          PreCancelled = recover mp.PreCancelled mh.PreCancelled
          OnCancel = mp.OnCancel + mh.OnCancel
          DieIds = mp.DieIds + mh.DieIds }

    | Ensuring(p, finSpec) ->
        let effP, mp = compile tracker nextId p
        let finEff, finId = leaf finSpec
        let finalizer = finEff |> Effect.map ignore

        // The rules documented on Effect.ensuring.
        let combine (o: Expected) : Expected =
            match o, finSpec.Outcome with
            | H, _ -> H
            | X, Die -> D(Set.singleton finId)
            | X, _ -> X
            | V v, Succeed -> V v
            | V _, Fail -> E(errorOf finId)
            | E e, (Succeed | Fail) -> E e
            | D ids, (Succeed | Fail) -> D ids
            | (V _ | E _), Die -> D(Set.singleton finId)
            | D ids, Die -> D(ids.Add finId)
            | o, Hang -> o

        let onCancel =
            if finSpec.Outcome = Die then
                // Cancelled with OperationCanceledException, or with a cleanup defect inside.
                Set.singleton (D(Set.singleton finId))
                + (mp.OnCancel |> Set.map (function D ids -> D(ids.Add finId) | o -> o))
            else
                mp.OnCancel

        Effect.ensuring finalizer effP,
        { Outcomes = mp.Outcomes |> Set.map combine
          PreCancelled = mp.PreCancelled |> Set.map combine
          OnCancel = onCancel
          DieIds = (if finSpec.Outcome = Die then mp.DieIds.Add finId else mp.DieIds) }

    | Permit p ->
        let eff, m = compile tracker nextId p
        let semaphore = (Semaphore.make 1 |> Effect.run ()).Result |> Result.defaultWith (fun () -> failwith "unreachable")
        // Already cancelled: it doesn't wait for a permit, so the program never runs.
        Semaphore.withPermit semaphore eff, { m with PreCancelled = Set.singleton X }

    | AcquireUseRelease(acqSpec, useProg, relSpec)
    | Scoped(acqSpec, useProg, relSpec) ->
        let acquire, acqId = leaf acqSpec
        let effUse, mu = compile tracker nextId useProg
        let relEff, relId = leaf relSpec
        let release _ = relEff |> Effect.map ignore

        let eff =
            match prog with
            | Scoped _ -> Effect.scoped (fun scope -> Scope.acquireRelease acquire release scope |> Effect.flatMap (fun _ -> effUse))
            | _ -> Effect.acquireUseRelease acquire (fun _ -> effUse) release

        // Once acquired, it behaves as ensuring with the release as finalizer.
        let afterAcquire (o: Expected) =
            match o, relSpec.Outcome with
            | H, _ -> H
            | X, Die -> D(Set.singleton relId)
            | X, _ -> X
            | V v, Succeed -> V v
            | V _, Fail -> E(errorOf relId)
            | E e, (Succeed | Fail) -> E e
            | D ids, (Succeed | Fail) -> D ids
            | (V _ | E _), Die -> D(Set.singleton relId)
            | D ids, Die -> D(ids.Add relId)
            | o, Hang -> o

        let outcomes =
            match leafExpected acqId acqSpec with
            | V _ -> mu.Outcomes |> Set.map afterAcquire
            | o -> Set.singleton o

        let preCancelled =
            match leafPreCancelled acqId acqSpec with
            | V _ -> mu.PreCancelled |> Set.map afterAcquire
            | o -> Set.singleton o

        let dieIds =
            mu.DieIds
            + (if acqSpec.Outcome = Die then Set.singleton acqId else Set.empty)
            + (if relSpec.Outcome = Die then Set.singleton relId else Set.empty)

        eff,
        { Outcomes = outcomes
          PreCancelled = preCancelled
          OnCancel =
            mu.OnCancel
            + (if relSpec.Outcome = Die then Set.singleton (D(Set.singleton relId)) else Set.empty)
          DieIds = dieIds }

    | Retry(times, attempts)
    | Repeat(times, attempts) ->
        let firstId = nextId.Value + 1
        nextId.Value <- nextId.Value + attempts.Length
        let probe = tracker.Sequence(firstId, attempts)
        let isRetry = match prog with Retry _ -> true | _ -> false

        // Run i (0-based) uses attempts[min i (len - 1)] with id firstId + that index.
        let runAt i =
            let k = min i (attempts.Length - 1)
            leafExpected (firstId + k) attempts.[k]

        let rec play i =
            match runAt i with
            | H -> H
            | X -> X
            | D ids -> D ids
            | E e when isRetry -> if i < times then play (i + 1) else E e
            | E e -> E e
            | V v when not isRetry -> if i < times then play (i + 1) else V v
            | V v -> V v

        let eff =
            if isRetry then EffectSchedule.retry (Schedule.recurs times) probe
            else EffectSchedule.repeat (Schedule.recurs times) probe

        // Already cancelled: the first run happens, and the schedule stops before a second one.
        let firstPreCancelled =
            match leafPreCancelled firstId attempts.[0] with
            | E _ when isRetry && times > 0 -> X
            | V _ when not isRetry && times > 0 -> X
            | o -> o

        eff,
        { Outcomes = Set.singleton (play 0)
          PreCancelled = Set.singleton firstPreCancelled
          OnCancel = Set.empty
          DieIds =
            attempts
            |> List.mapi (fun k s -> if s.Outcome = Die then Some(firstId + k) else None)
            |> List.choose id
            |> Set.ofList }

    | Guarded(n, p) ->
        let eff, m = compile tracker nextId p
        // Already cancelled: it doesn't wait for permits, so the program never runs. It may wait
        // for them forever when the other Guarded nodes that may hang can hold too many of the 2.
        let heldForever = tracker.HangingPermits - (if mayHang p then n else 0)

        Semaphore.withPermits n tracker.Semaphore eff,
        { m with
            Outcomes = (if heldForever + n > 2 then m.Outcomes.Add H else m.Outcomes)
            PreCancelled = Set.singleton X }

    | ForkInterrupt(p, q) ->
        let effP, mp = compile tracker nextId p
        let effQ, mq = compile tracker nextId q

        effect {
            let! fiber = EffectConcurrency.forkEffect effP
            return! effQ |> Effect.ensuring (Fiber.interrupt fiber)
        },
        // How the fiber ends is not reported: interrupt ignores it.
        { mq with DieIds = mq.DieIds + mp.DieIds }

    | Forked p ->
        let effP, mp = compile tracker nextId p

        EffectConcurrency.forkEffect effP
        |> Effect.map (fun fiber ->
            tracker.Forks.Enqueue(fun () ->
                let (Effect wait) = Fiber.await fiber
                wait () Threading.CancellationToken.None :> Task)

            0),
        { Outcomes = Set.singleton (V 0)
          PreCancelled = Set.singleton (V 0)
          OnCancel = Set.empty
          DieIds = mp.DieIds }

    | ZipPar(p, q) ->
        let effP, mp = compile tracker nextId p
        let effQ, mq = compile tracker nextId q
        let notFailing (s: Set<Expected>) = s |> Set.exists (fun o -> not (isFailure o))

        let outcomes =
            Set.ofList [ for a in values mp.Outcomes do for b in values mq.Outcomes -> V(a + b) ]
            + failures mp.Outcomes
            + failures mq.Outcomes
            + (if (hasH mp.Outcomes && notFailing mq.Outcomes) || (hasH mq.Outcomes && notFailing mp.Outcomes) then
                   Set.singleton H
               else
                   Set.empty)

        let preCancelled =
            Set.ofList [ for a in values mp.PreCancelled do for b in values mq.PreCancelled -> V(a + b) ]
            + failures mp.PreCancelled
            + failures mq.PreCancelled
            + (if mp.PreCancelled.Contains X || mq.PreCancelled.Contains X then Set.singleton X else Set.empty)

        EffectConcurrency.zipPar effP effQ |> Effect.map (fun (a, b) -> a + b),
        { Outcomes = outcomes
          PreCancelled = preCancelled
          OnCancel = mp.OnCancel + mq.OnCancel
          DieIds = mp.DieIds + mq.DieIds }

    | RaceAll ps
    | RaceFirst ps ->
        let compiled = ps |> List.map (compile tracker nextId)
        let effs = compiled |> List.map fst
        let models = compiled |> List.map snd
        let all = models |> List.map (fun m -> m.Outcomes) |> Set.unionMany

        let outcomes =
            match prog with
            | RaceAll _ ->
                // First success wins; a defect ends the race; an error only when all fail.
                let errors = if models |> List.forall (fun m -> hasE m.Outcomes) then all |> Set.filter (function E _ -> true | _ -> false) else Set.empty
                let hangs = models |> List.exists (fun m -> hasH m.Outcomes) && models |> List.forall (fun m -> hasH m.Outcomes || hasE m.Outcomes)
                (all |> Set.filter (function V _ | D _ -> true | _ -> false)) + errors + (if hangs then Set.singleton H else Set.empty)
            | _ ->
                // The first to finish wins, whatever it ended with.
                let hangs = models |> List.forall (fun m -> hasH m.Outcomes)
                all.Remove H + (if hangs then Set.singleton H else Set.empty)

        let eff =
            match prog with
            | RaceAll _ -> EffectConcurrency.raceAll effs
            | _ -> EffectConcurrency.raceFirst effs

        // Already cancelled: the racers are never started, and the race ends with the cancellation.
        let preCancelled = Set.singleton X

        eff,
        { Outcomes = outcomes
          PreCancelled = preCancelled
          OnCancel = models |> List.map (fun m -> m.OnCancel) |> Set.unionMany
          DieIds = models |> List.map (fun m -> m.DieIds) |> Set.unionMany }

    | Timeout(ms, p) ->
        let effP, mp = compile tracker nextId p

        EffectConcurrency.timeout (TimeSpan.FromMilliseconds(float ms)) effP
        |> Effect.map (function Some v -> v | None -> -1),
        { mp with
            // In time: what p ends with. Too late: None (-1), or a cleanup defect of p.
            Outcomes = mp.Outcomes.Remove H + Set.singleton (V -1) + mp.OnCancel
            // Already cancelled: never "timed out" (None). If the timer fires first (p ignores the
            // token), it ends with the cancellation.
            PreCancelled = mp.PreCancelled + mp.OnCancel + Set.singleton X }

    | Supervised(children, parent) ->
        let compiledChildren = children |> List.map (compile tracker nextId)
        let effParent, mParent = compile tracker nextId parent
        let childModels = compiledChildren |> List.map snd

        // A child that dies (on its own, or during its cleanup when cancelled) surfaces as a
        // defect; its other outcomes are discarded.
        let childDefects =
            childModels |> List.map (fun m -> defectsOf m.Outcomes + m.OnCancel) |> Set.unionMany

        EffectConcurrency.supervised (compiledChildren |> List.map fst) effParent,
        { Outcomes = mParent.Outcomes + childDefects
          PreCancelled =
            mParent.PreCancelled
            + (childModels |> List.map (fun m -> defectsOf m.PreCancelled + m.OnCancel) |> Set.unionMany)
          OnCancel = mParent.OnCancel + childDefects
          DieIds = (childModels |> List.map (fun m -> m.DieIds) |> Set.unionMany) + mParent.DieIds }

    | ForEachPar(_, ps)
    | MapEffectPar(_, ps)
    | MergeAll ps ->
        let compiled = ps |> List.map (compile tracker nextId)
        let effs = compiled |> List.map fst
        let models = compiled |> List.map snd
        let allValues = models |> List.map (fun m -> values m.Outcomes)

        // The first failure cancels the others, so it can hang only when no member fails. With
        // fewer workers than members, a hanging member can also keep a later failing one from
        // ever starting.
        let someHang = models |> List.exists (fun m -> hasH m.Outcomes)
        let noneMustFail = models |> List.forall (fun m -> m.Outcomes |> Set.exists (fun o -> not (isFailure o)))

        let mayHang =
            match prog with
            | ForEachPar(maxParallel, ps)
            | MapEffectPar(maxParallel, ps) when maxParallel < ps.Length -> someHang
            | _ -> someHang && noneMustFail

        // mergeAll and mapEffectPar never hide a defect: when the first failure is a defect, the
        // defects of the other members that end after it (dying on their own, or in their
        // cleanup once cancelled) are reported with it, as one defect of all their probes.
        let combinedDefects =
            match prog with
            | MergeAll _
            | MapEffectPar _ ->
                let defectsOf (m: Model) =
                    (m.Outcomes + m.OnCancel) |> Seq.choose (function D ids -> Some ids | _ -> None) |> List.ofSeq

                // Every way to pick one defect from each of at least two members.
                let rec picks (ms: Model list) : Set<int> list list =
                    match ms with
                    | [] -> [ [] ]
                    | m :: rest ->
                        let later = picks rest
                        later @ [ for d in defectsOf m do for p in later -> d :: p ]

                picks models
                |> List.filter (fun p -> p.Length >= 2)
                |> List.map (fun p -> D(Set.unionMany p))
                |> Set.ofList
            | _ -> Set.empty

        let outcomes =
            (if allValues |> List.forall (fun vs -> not vs.IsEmpty) then sums allValues |> List.map V |> Set.ofList else Set.empty)
            + (models |> List.map (fun m -> failures m.Outcomes) |> Set.unionMany)
            + combinedDefects
            + (if mayHang then Set.singleton H else Set.empty)

        let eff =
            match prog with
            | ForEachPar(maxParallel, _) -> EffectConcurrency.forEachPar maxParallel effs id |> Effect.map List.sum
            | MapEffectPar(maxParallel, _) ->
                Stream.fromList effs |> Stream.mapEffectPar maxParallel id |> Stream.runFold 0 (+)
            | _ ->
                effs
                |> List.map Stream.fromEffect
                |> Stream.mergeAll
                |> Stream.runFold 0 (+)

        eff,
        { Outcomes = outcomes
          // Already cancelled: forEachPar starts nothing and mergeAll ends with the cancellation,
          // except mergeAll of a single stream, which is that stream.
          PreCancelled =
            match prog, models with
            | MergeAll _, [ only ] -> only.PreCancelled
            | _ -> Set.singleton X
          OnCancel = models |> List.map (fun m -> m.OnCancel) |> Set.unionMany
          DieIds = models |> List.map (fun m -> m.DieIds) |> Set.unionMany }

/// Runs prog once and returns the contract violations found, if any. cancelAfterMs cancels the run
/// from outside; a program that may hang is always cancelled (after 15 ms when not asked to).
let violationsAsync (prog: Prog) (cancelAfterMs: int option) : Task<string list> = task {
    let tracker = Tracker()
    let all = nodes prog
    tracker.Semaphore <- (Semaphore.make 2 |> Effect.run ()).Result |> Result.defaultWith (fun () -> failwith "unreachable")
    tracker.HangingPermits <- all |> List.sumBy (function Guarded(n, p) when mayHang p -> n | _ -> 0)
    let forks = all |> List.exists (function Forked _ -> true | _ -> false)
    let eff, model = compile tracker (ref 0) prog
    let cancelAt = if cancelAfterMs.IsNone && hasH model.Outcomes then Some 15 else cancelAfterMs
    let cancelled = cancelAt.IsSome
    let! observed = observeFull cancelAt (fun () -> true) forks 5000 eff

    // Fibers forked without being joined stop once the run's token is cancelled: wait for each
    // (a fiber may start only after the run has returned), for 5 s at most outside Coyote, which
    // reports one that never ends as a deadlock. A fiber forked by one of them is queued before
    // that one ends.
    if forks then
        let mutable next = tracker.Forks.TryDequeue()

        while fst next do
            let ended = task { try do! (snd next) () with _ -> () }

            if underCoyote then
                do! ended
            else
                let! _ = Task.WhenAny(ended, Task.Delay 5000)
                ()

            next <- tracker.Forks.TryDequeue()

    let accepted =
        match observed, cancelAt with
        // Cancelled before it started: what the pre-cancelled model allows, exactly.
        | Value v, Some 0 -> model.PreCancelled.Contains(V v)
        | TypedError e, Some 0 -> model.PreCancelled.Contains(E e)
        | Defect ids, Some 0 -> model.PreCancelled.Contains(D ids)
        | Cancelled, Some 0 -> model.PreCancelled.Contains X
        | Value v, _ -> model.Outcomes.Contains(V v)
        | TypedError e, _ -> model.Outcomes.Contains(E e)
        | Defect ids, _ ->
            model.Outcomes.Contains(D ids)
            || model.OnCancel.Contains(D ids)
            // Cancelled from outside while running: cleanup defects of any probe that may die
            // can surface.
            || (cancelled && Set.isSubset ids model.DieIds)
        | Cancelled, _ -> cancelled
        | Foreign _, _
        | ThrewSynchronously _, _
        | DidNotFinish, _ -> false

    return
        [ if not accepted then
              let expected =
                  String.Join(", ", (if cancelAt = Some 0 then model.PreCancelled else model.Outcomes) |> Seq.map (sprintf "%A"))
              let how = match cancelAt with Some ms -> $"cancelled after {ms} ms" | None -> "not cancelled"
              yield $"ended with {observed} ({how}); expected one of [{expected}]"

          // Checked once the run has ended: nothing it started may still be running.
          match observed with
          | DidNotFinish
          | ThrewSynchronously _ -> ()
          | _ ->
              if tracker.Running <> 0 then
                  if forks then
                      yield $"{tracker.Running} probe(s) still running after the run returned and its token was cancelled"
                  else
                      yield $"{tracker.Running} probe(s) still running after the effect returned" ]
}

/// violationsAsync, waited for.
let violations (prog: Prog) (cancelAfterMs: int option) : string list =
    (violationsAsync prog cancelAfterMs).GetAwaiter().GetResult()
