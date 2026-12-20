/// Streams built from the library's operators over probes, and the invariants every run must keep.
///
/// Unlike Programs.fs, there is no exact model of what a stream emits (zip pairs, merge
/// interleavings): the checks are the rules every operator documents, whatever it emits.
/// - A defect is never hidden: every probe that died, and a consumer that died, is in the
///   defect the run ends with.
/// - Nothing outlives the stream: no probe is still running once the run has returned.
/// - A finalizer runs once if anything in its stream started, and never more than once.
/// - The consumer is never called again once it stopped or died.
/// - Without a probe that hangs, and without cancellation, the run ends.
/// - A typed error the run ends with is the error of a probe that failed.
module Eff.Contract.StreamPrograms

open System
open System.Threading
open Eff
open Eff.Contract.Probes

type SProg =
    /// Each spec, in order, as one item: a probe whose value is emitted. A failing probe ends the
    /// stream with its typed error, a dying one with its defect, a hanging one never ends.
    | Src of Spec list
    /// Stream.ensuring with a probe as finalizer (it never hangs).
    | SEnsuring of SProg * finalizer: Spec
    | SBuffer of capacity: int * SProg
    | SZip of SProg * SProg
    | SMerge of SProg list
    /// Stream.mapEffectPar where the nth item started runs the nth spec (the last one repeats).
    | SMapPar of maxParallel: int * SProg * items: Spec list
    | SCatchAll of SProg * handler: SProg
    | STake of int * SProg
    | SConcat of SProg * SProg
    /// Stream.flatMapPar: the kth item of the upstream in a run runs the kth program (none past
    /// the last).
    | SFlatMapPar of maxParallel: int * SProg * inners: SProg list
    /// Stream.groupedWithin, flattened back into items: the same items, in the same order.
    | SGroupedWithin of size: int * ms: int * SProg
    | SDebounce of ms: int * SProg
    /// Stream.retry with Schedule.recurs times.
    | SRetry of times: int * SProg
    /// Stream.repeat with Schedule.recurs times.
    | SRepeat of times: int * SProg
    /// Two broadcast branches, zipped.
    | SBroadcast of capacity: int * SProg
    /// Two broadcast branches, merged, the first stopping after k items.
    | SBroadcastTake of capacity: int * k: int * SProg
    /// The two sides of a partition (even and odd items), merged.
    | SPartition of capacity: int * SProg

/// How the run consumes the stream.
type Consumer =
    | ReadAll
    /// The consumer answers "no more" (false) on the kth item.
    | StopAfter of int
    /// The consumer throws ProbeDefect 0 on the kth item.
    | DieAfter of int

/// The id of the consumer's defect.
[<Literal>]
let ConsumerId = 0

type private Compiled =
    { Stream: Stream<unit, string, int>
      /// May not end until cancelled.
      MayHang: bool
      /// For a stream whose items come in a fixed order: the items it emits when nothing
      /// cancels it and the consumer reads everything, and whether it then ends successfully
      /// (false: with a failure after those items). None when the order is not fixed.
      Items: (int list * bool) option
      /// For a debounced stream of a fixed order: the items of the upstream. What comes out
      /// keeps their order and always ends with the last of them.
      Debounced: int list option
      /// The items, in any order, and whether the stream then ends with Ok.
      Unordered: (int list * bool) option }

/// A stream that runs build in a scope of its own, closed when the stream ends.
let private scopedStream (build: Scope<unit, string> -> Effect<unit, string, Stream<unit, string, int>>) : Stream<unit, string, int> =
    Stream(fun r ct emit ->
        let (Effect f) =
            Effect.scoped (fun scope ->
                effect {
                    let! (Stream run) = build scope
                    return! Effect(fun r ct -> run r ct emit)
                })

        f r ct)

/// runs: how many times the stream may be run (a retry or repeat around it runs it again).
let rec private compile (tracker: Tracker) (nextId: int ref) (finalizers: ResizeArray<int * int * int * int>) (runs: int) (prog: SProg) : Compiled =
    let fresh () =
        nextId.Value <- nextId.Value + 1
        nextId.Value

    match prog with
    | Src specs ->
        let ids = specs |> List.map (fun s -> fresh (), s)
        let probes = ids |> List.map (fun (id, s) -> tracker.Probe(id, s)) |> List.toArray
        let succeeding = ids |> List.takeWhile (fun (_, s) -> s.Outcome = Succeed) |> List.map fst

        { Stream = Stream.fromList [ 0 .. probes.Length - 1 ] |> Stream.mapEffect (fun i -> probes.[i])
          MayHang = specs |> List.exists (fun s -> s.Outcome = Hang)
          Items = Some(succeeding, succeeding.Length = specs.Length)
          Debounced = None; Unordered = None }

    | SEnsuring(p, finSpec) ->
        let first = nextId.Value + 1
        let inner = compile tracker nextId finalizers runs p
        let last = nextId.Value
        let finId = fresh ()
        finalizers.Add((finId, first, last, runs))
        let finalizer = tracker.Probe(finId, finSpec) |> Effect.map ignore
        // A finalizer that fails or dies makes a stream that ended successfully end with that
        // failure, after the same items.
        let items = inner.Items |> Option.map (fun (xs, ok) -> xs, ok && finSpec.Outcome = Succeed)
        { inner with Stream = inner.Stream |> Stream.ensuring finalizer; Items = items }

    | SBuffer(capacity, p) ->
        let inner = compile tracker nextId finalizers runs p
        { inner with Stream = inner.Stream |> Stream.buffer capacity }

    | SZip(a, b) ->
        let ca = compile tracker nextId finalizers runs a
        let cb = compile tracker nextId finalizers runs b
        { Stream = Stream.zipWith (+) ca.Stream cb.Stream; MayHang = ca.MayHang || cb.MayHang; Items = None; Debounced = None; Unordered = None }

    | SMerge ps ->
        let cs = ps |> List.map (compile tracker nextId finalizers runs)
        { Stream = cs |> List.map (fun c -> c.Stream) |> Stream.mergeAll; MayHang = cs |> List.exists (fun c -> c.MayHang); Items = None; Debounced = None; Unordered = None }

    | SMapPar(n, p, items) ->
        let inner = compile tracker nextId finalizers runs p
        let firstId = nextId.Value + 1
        nextId.Value <- nextId.Value + items.Length
        let item = tracker.Sequence(firstId, items)

        { Stream = inner.Stream |> Stream.mapEffectPar n (fun _ -> item)
          MayHang = inner.MayHang || items |> List.exists (fun s -> s.Outcome = Hang)
          Items = None; Debounced = None; Unordered = None }

    | SCatchAll(p, h) ->
        let cp = compile tracker nextId finalizers runs p
        let ch = compile tracker nextId finalizers runs h
        // A stream that ends successfully never reaches its handler; otherwise which failure it
        // ended with (a typed error, or a defect the handler doesn't see) isn't tracked.
        let items =
            match cp.Items with
            | Some(_, true) -> cp.Items
            | _ -> None

        { Stream = cp.Stream |> Stream.catchAll (fun _ -> ch.Stream); MayHang = cp.MayHang || ch.MayHang; Items = items; Debounced = None; Unordered = None }

    | STake(k, p) ->
        let inner = compile tracker nextId finalizers runs p
        let items =
            inner.Items
            |> Option.map (fun (xs, ok) -> List.truncate k xs, ok || xs.Length >= k)

        { inner with Stream = inner.Stream |> Stream.take k; Items = items; Debounced = None; Unordered = None }

    | SConcat(a, b) ->
        let ca = compile tracker nextId finalizers runs a
        let cb = compile tracker nextId finalizers runs b
        let items =
            match ca.Items, cb.Items with
            | Some(xs, true), Some(ys, ok) -> Some(xs @ ys, ok)
            | Some(xs, false), _ -> Some(xs, false)
            | _ -> None

        { Stream = Stream.concat ca.Stream cb.Stream; MayHang = ca.MayHang || cb.MayHang; Items = items; Debounced = None; Unordered = None }

    | SFlatMapPar(n, outer, inners) ->
        let co = compile tracker nextId finalizers runs outer
        let cis = inners |> List.map (compile tracker nextId finalizers runs) |> List.toArray
        let started = ref 0

        let inner _ =
            let k = Interlocked.Increment(&started.contents) - 1
            if k < cis.Length then cis.[k].Stream else Stream.empty

        let (Stream run) = co.Stream |> Stream.flatMapPar n inner

        { Stream =
            Stream(fun r ct emit ->
                // Each run starts from the first program.
                Volatile.Write(&started.contents, 0)
                run r ct emit)
          MayHang = co.MayHang || cis |> Array.exists (fun c -> c.MayHang)
          Items = None
          Debounced = None; Unordered = None }

    | SGroupedWithin(size, ms, p) ->
        let inner = compile tracker nextId finalizers runs p

        { inner with
            Stream =
                inner.Stream
                |> Stream.groupedWithin size (TimeSpan.FromMilliseconds(float ms))
                |> Stream.flatMap Stream.fromList }

    | SDebounce(ms, p) ->
        let inner = compile tracker nextId finalizers runs p
        // Only a debounce of a stream whose order is fixed, read to the end, is checked.
        let debounced = inner.Items |> Option.map fst
        { inner with Stream = inner.Stream |> Stream.debounce (TimeSpan.FromMilliseconds(float ms)); Items = None; Debounced = debounced; Unordered = None }

    | SRetry(times, p) ->
        let inner = compile tracker nextId finalizers (runs * (times + 1)) p
        { inner with Stream = inner.Stream |> Stream.retry (Schedule.recurs times); Items = None; Debounced = None; Unordered = None }

    | SRepeat(times, p) ->
        let inner = compile tracker nextId finalizers (runs * (times + 1)) p
        { inner with Stream = inner.Stream |> Stream.repeat (Schedule.recurs times); Items = None; Debounced = None; Unordered = None }

    | SBroadcast(capacity, p) ->
        let inner = compile tracker nextId finalizers runs p

        let stream =
            scopedStream (fun scope ->
                inner.Stream
                |> Stream.broadcast 2 capacity scope
                |> Effect.map (fun bs -> Stream.zipWith (+) bs.[0] bs.[1]))

        { inner with
            Stream = stream
            Items = inner.Items |> Option.map (fun (xs, ok) -> List.map ((*) 2) xs, ok)
            Debounced = None
            Unordered = None }

    | SBroadcastTake(capacity, k, p) ->
        let inner = compile tracker nextId finalizers runs p

        let stream =
            scopedStream (fun scope ->
                inner.Stream
                |> Stream.broadcast 2 capacity scope
                |> Effect.map (fun bs -> Stream.merge (Stream.take k bs.[0]) bs.[1]))

        { inner with
            Stream = stream
            Items = None
            Debounced = None
            Unordered = inner.Items |> Option.map (fun (xs, ok) -> List.truncate k xs @ xs, ok) }

    | SPartition(capacity, p) ->
        let inner = compile tracker nextId finalizers runs p

        let stream =
            scopedStream (fun scope ->
                inner.Stream
                |> Stream.partition (fun x -> x % 2 = 0) capacity scope
                |> Effect.map (fun (evens, odds) -> Stream.merge evens odds))

        { inner with Stream = stream; Items = None; Debounced = None; Unordered = inner.Items }

let private check (autoCancel: bool) (prog: SProg) (consumer: Consumer) (cancelAfterMs: int option) : Threading.Tasks.Task<string list> = task {
    let tracker = Tracker()
    let finalizers = ResizeArray<int * int * int * int>()
    let compiled = compile tracker (ref ConsumerId) finalizers 1 prog
    // A stream that may hang is cancelled (after 15 ms when not asked to), unless the check is
    // that it ends on its own.
    let autoCancelled = autoCancel && cancelAfterMs.IsNone && compiled.MayHang
    let cancelAt = if autoCancelled then Some 15 else cancelAfterMs

    let calls = ref 0
    let delivered = Collections.Concurrent.ConcurrentQueue<int>()
    let mutable callsAfterEnd = 0
    let stopped = ref false

    // The consumer, called directly by the stream: false is "no more", as from take.
    let onItem (item: int) : Threading.Tasks.Task<bool> =
        let n = Interlocked.Increment(&calls.contents)
        delivered.Enqueue item

        if Volatile.Read(&stopped.contents) then
            Interlocked.Increment(&callsAfterEnd) |> ignore

        match consumer with
        | DieAfter k when n = k ->
            Volatile.Write(&stopped.contents, true)
            tracker.RecordDeath ConsumerId
            raise (ProbeDefect ConsumerId)
        | StopAfter k when n >= k ->
            Volatile.Write(&stopped.contents, true)
            Threading.Tasks.Task.FromResult false
        | _ -> Threading.Tasks.Task.FromResult true

    let (Stream runStream) = compiled.Stream
    let run: Effect<unit, string, int> =
        Effect(fun r ct ->
            task {
                match! runStream r ct onItem with
                | Ok() -> return Ok 0
                | Error e -> return Error e
            })
    // The automatic cancellation of a stream that may hang is skipped once the consumer has
    // stopped or died: from then on, the stream must end on its own, whatever still hangs in it.
    let! observed =
        if autoCancelled then observeWhen cancelAt (fun () -> not (Volatile.Read(&stopped.contents))) 5000 run
        else observe cancelAt 5000 run
    let died = tracker.DiedIds
    let startedIds = tracker.StartedIds

    return
        [ match observed with
          | DidNotFinish ->
              if Volatile.Read(&stopped.contents) then
                  yield "did not end within 5 s after the consumer stopped"
              elif cancelAt.IsSome then
                  yield "did not end within 5 s although it was cancelled"
              elif compiled.MayHang then
                  yield "did not end within 5 s: a failure did not stop the streams that hang"
              else
                  yield "did not end within 5 s, with no probe that hangs"
          | ThrewSynchronously ex -> yield $"Effect.run threw synchronously: {ex}"
          | Foreign ex -> yield $"ended with a foreign exception: {ex}"
          | _ -> ()

          // A defect is never hidden.
          match observed with
          | DidNotFinish
          | ThrewSynchronously _
          | Foreign _ -> ()
          | Defect ids when Set.isSubset died ids -> ()
          | _ when died.IsEmpty -> ()
          | other -> yield $"probe(s) {Set.toList died} died, but the run ended with {other}"

          // A typed error comes from a probe that failed.
          match observed with
          | TypedError e when not (tracker.FailedIds |> Set.exists (fun id -> errorOf id = e)) ->
              yield $"ended with typed error {e}, which no probe returned"
          | _ -> ()

          // A stream whose items come in a fixed order delivers exactly those items.
          match compiled.Items, cancelAt with
          | Some(items, _), None ->
              let expected =
                  match consumer with
                  | ReadAll -> items
                  | StopAfter k
                  | DieAfter k -> List.truncate k items

              let got = List.ofSeq delivered

              if got <> expected then
                  yield $"delivered {got}, expected {expected}"
          | _ -> ()

          // A debounced stream of a fixed order keeps the order and always ends with the last item.
          match compiled.Debounced, cancelAt, consumer with
          | Some items, None, ReadAll ->
              let got = List.ofSeq delivered

              let rec isSubsequence (xs: int list) (ys: int list) =
                  match xs, ys with
                  | [], _ -> true
                  | _, [] -> false
                  | x :: xt, y :: yt -> if x = y then isSubsequence xt yt else isSubsequence xs yt

              if not (isSubsequence got items) then
                  yield $"debounce delivered {got}, not in the order of {items}"
              elif not items.IsEmpty && List.tryLast got <> List.tryLast items then
                  yield $"debounce delivered {got}, without the last item of {items}"
          | _ -> ()

          // The consumer is never called once it stopped or died.
          match compiled.Unordered, cancelAt with
          | Some(items, ok), None ->
              let got = List.ofSeq delivered
              let count xs = xs |> List.countBy id |> Map.ofList
              let expected = count items

              let extra =
                  count got
                  |> Map.toList
                  |> List.filter (fun (x, n) -> n > (expected |> Map.tryFind x |> Option.defaultValue 0))

              if not extra.IsEmpty then
                  yield $"delivered {got}, not all among {items}"
              elif consumer = ReadAll && ok && List.sort got <> List.sort items then
                  yield $"delivered {got}, expected {items} in any order"
          | _ -> ()

          if callsAfterEnd > 0 then
              let how = match consumer with DieAfter _ -> "died" | _ -> "stopped"
              yield $"the consumer was called {callsAfterEnd} more time(s) after it {how}"

          match observed with
          | DidNotFinish
          | ThrewSynchronously _ -> ()
          | _ ->
              // Nothing outlives the stream.
              if tracker.Running <> 0 then
                  yield $"{tracker.Running} probe(s) still running after the run returned"

              // A finalizer runs once if its stream started anything, and never more.
              for (finId, first, last, maxRuns) in finalizers do
                  let runs = startedIds |> List.filter ((=) finId) |> List.length
                  let innerStarted = startedIds |> List.exists (fun id -> id >= first && id <= last)

                  if runs > maxRuns then
                      yield $"finalizer {finId} ran {runs} times, more than the {maxRuns} run(s) of its stream"
                  elif innerStarted && runs = 0 then
                      yield $"finalizer {finId} never ran, though its stream started" ]
}

/// Runs prog with consumer, cancelling it after cancelAfterMs when given (and after 15 ms when it
/// may hang), and returns the invariants it broke, if any.
let violationsAsync (prog: SProg) (consumer: Consumer) (cancelAfterMs: int option) : Threading.Tasks.Task<string list> =
    check true prog consumer cancelAfterMs

/// violationsAsync, waited for.
let violations (prog: SProg) (consumer: Consumer) (cancelAfterMs: int option) : string list =
    (check true prog consumer cancelAfterMs).GetAwaiter().GetResult()

/// Runs prog, which must end on its own although some of it hangs (a failure elsewhere stops
/// it), without cancelling it, and returns the invariants it broke, if any.
let violationsWithoutCancel (prog: SProg) (consumer: Consumer) : string list =
    (check false prog consumer None).GetAwaiter().GetResult()
