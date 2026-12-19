namespace Eff

open System
open System.Collections.Concurrent
open System.Collections.Generic
open System.Runtime.CompilerServices
open System.Runtime.ExceptionServices
open System.Threading
open System.Threading.Tasks

type Layer<'RIn, 'E, 'ROut> =
    { Build: 'RIn -> CancellationToken -> Task<Result<'ROut * (unit -> Task<unit>), 'E>> }

/// One shared layer within a build: started once, and only its first user gets the real release.
type private MemoEntry(start: unit -> obj) =
    let built = lazy (start ())
    let mutable claims = 0
    member _.Built = built.Value
    member _.ClaimRelease() = Interlocked.Increment(&claims) = 1

/// A shared layer is identified by the layer value (by reference) and the input it was built from
/// (by Equals): the same layer composed onto two different inputs gives two instances.
[<CustomEquality; NoComparison>]
type private MemoKey =
    { Layer: obj
      Input: obj }

    override this.Equals(other) =
        match other with
        | :? MemoKey as k -> obj.ReferenceEquals(this.Layer, k.Layer) && obj.Equals(this.Input, k.Input)
        | _ -> false

    override this.GetHashCode() =
        HashCode.Combine(RuntimeHelpers.GetHashCode this.Layer, (if isNull this.Input then 0 else this.Input.GetHashCode()))

/// The layers built so far by one call to Layer.build / buildAndRun (or one Layer.fresh). Closed
/// once that build has finished: work it started in the background, which still sees it through
/// its execution context, then builds new instances instead of getting already-released ones.
[<AllowNullLiteral>]
type private MemoMap() =
    member val Entries = ConcurrentDictionary<MemoKey, MemoEntry>()
    member val Closed = false with get, set

module Layer =

    /// The memo map of the build in progress, flowing through awaits.
    let private currentBuild = AsyncLocal<MemoMap>()

    /// Layers marked with Layer.fresh: never shared.
    let private freshLayers = ConditionalWeakTable<obj, obj>()

    let private noRelease () = Task.FromResult(())

    /// Calls f, moving to a fresh thread-pool stack when the current one is nearly exhausted:
    /// building or releasing a deep layer graph recurses once per layer.
    let private onSafeStack (f: unit -> Task<'T>) : Task<'T> =
        if RuntimeHelpers.TryEnsureSufficientExecutionStack() then f () else Task.Run<'T>(fun () -> f ())

    /// Runs f, capturing a synchronous or asynchronous exception as a value.
    let private attempt (f: unit -> Task<'T>) : Task<Choice<'T, exn>> =
        task {
            try
                let! value = onSafeStack f
                return Choice1Of2 value
            with ex ->
                return Choice2Of2 ex
        }

    let private rethrow (ex: exn) : 'T =
        ExceptionDispatchInfo.Capture(ex).Throw()
        Unchecked.defaultof<'T>

    /// Runs every release in order, even when one throws. A single failure is rethrown as is;
    /// several become an AggregateException holding all of them.
    let private releaseAll (releases: (unit -> Task<unit>) list) : Task<unit> =
        task {
            let errors = ResizeArray<exn>()

            for release in releases do
                match! attempt release with
                | Choice1Of2() -> ()
                | Choice2Of2 ex -> errors.Add ex

            if errors.Count = 1 then
                return rethrow errors.[0]
            elif errors.Count > 1 then
                return raise (AggregateException(errors))
        }

    /// After ex was thrown while building, releases what was already built, then rethrows ex
    /// (or an AggregateException with ex and the release failure).
    let private releaseAndRethrow (ex: exn) (release: unit -> Task<unit>) : Task<'T> =
        task {
            match! attempt release with
            | Choice1Of2() -> return rethrow ex
            | Choice2Of2 releaseEx -> return raise (AggregateException(ex, releaseEx))
        }

    /// Builds the next layer on top of an already-built one. If the next build fails or throws,
    /// the built one is released; on success both are released together, newest first.
    let private buildOnTop
        (release1: unit -> Task<unit>)
        (buildNext: unit -> Task<Result<'R2 * (unit -> Task<unit>), 'E>>)
        (combine: 'R2 -> 'ROut)
        : Task<Result<'ROut * (unit -> Task<unit>), 'E>> =
        task {
            match! attempt buildNext with
            | Choice1Of2(Ok(r2, release2)) -> return Ok(combine r2, (fun () -> releaseAll [ release2; release1 ]))
            | Choice1Of2(Error e) ->
                do! release1 ()
                return Error e
            | Choice2Of2 ex -> return! releaseAndRethrow ex release1
        }

    /// Calls a layer's Build, turning a synchronous throw into a faulted (or cancelled) Task.
    let private startBuild (layer: Layer<'RIn, 'E, 'ROut>) (rIn: 'RIn) (ct: CancellationToken) =
        try
            onSafeStack (fun () -> layer.Build rIn ct)
        with
        | :? OperationCanceledException as oce -> Task.FromCanceled<_>(if oce.CancellationToken.IsCancellationRequested then oce.CancellationToken else CancellationToken(true))
        | ex -> Task.FromException<_>(ex)

    /// Builds a layer inside the current build: a layer already built in this build (same value,
    /// same input) is shared instead of being built again, and is released once, by its first user.
    /// Only live instances are shared: a failed build, or an instance once released, is forgotten,
    /// so building it again (a retry) really builds it again.
    let private buildShared
        (layer: Layer<'RIn, 'E, 'ROut>)
        (rIn: 'RIn)
        (ct: CancellationToken)
        : Task<Result<'ROut * (unit -> Task<unit>), 'E>> =
        let memo = currentBuild.Value
        let mutable marker = null

        if isNull memo || memo.Closed || freshLayers.TryGetValue(layer, &marker) then
            startBuild layer rIn ct
        else
            let key = { Layer = box layer; Input = box rIn }
            let entry = memo.Entries.GetOrAdd(key, fun _ -> MemoEntry(fun () -> box (startBuild layer rIn ct)))
            let forget () = memo.Entries.TryRemove(KeyValuePair(key, entry)) |> ignore

            task {
                match! attempt (fun () -> entry.Built :?> Task<Result<'ROut * (unit -> Task<unit>), 'E>>) with
                | Choice1Of2(Ok(rOut, release)) ->
                    if entry.ClaimRelease() then
                        return Ok(rOut, (fun () -> forget (); release ()))
                    else
                        return Ok(rOut, noRelease)
                | Choice1Of2(Error e) ->
                    forget ()
                    return Error e
                | Choice2Of2 ex ->
                    forget ()
                    return rethrow ex
            }

    /// Runs a build with its own memo map, closed once the build has finished.
    let private inNewBuild (run: unit -> Task<'T>) : Task<'T> =
        let previous = currentBuild.Value
        let memo = MemoMap()
        currentBuild.Value <- memo

        try
            let built =
                try
                    run ()
                with ex ->
                    Task.FromException<'T>(ex)

            built.ContinueWith(
                (fun (_: Task<'T>) -> memo.Closed <- true),
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default)
            |> ignore

            built
        finally
            currentBuild.Value <- previous

    /// Marks a layer as never shared: every use builds a new instance of it and of everything it
    /// is made of, with its own memo map, as in ZIO and Effect-TS.
    let fresh (layer: Layer<'RIn, 'E, 'ROut>) : Layer<'RIn, 'E, 'ROut> =
        let copy = { Build = fun rIn ct -> inNewBuild (fun () -> startBuild layer rIn ct) }
        freshLayers.AddOrUpdate(copy, null)
        copy

    let fromEffect (eff: Effect<'RIn, 'E, 'ROut>) : Layer<'RIn, 'E, 'ROut> =
        { Build = fun rIn ct ->
            task {
                let (Effect f) = eff
                match! f rIn ct with
                | Ok rOut -> return Ok(rOut, fun () -> task { () })
                | Error e -> return Error e
            } }

    let scoped (acquire: Effect<'RIn, 'E, 'ROut>) (release: 'ROut -> Task<unit>) : Layer<'RIn, 'E, 'ROut> =
        { Build = fun rIn ct ->
            task {
                let (Effect f) = acquire
                match! f rIn ct with
                | Ok rOut -> return Ok(rOut, fun () -> release rOut)
                | Error e -> return Error e
            } }

    let scopedDisposable (acquire: Effect<'RIn, 'E, #IDisposable>) : Layer<'RIn, 'E, #IDisposable> =
        { Build = fun rIn ct ->
            task {
                let (Effect f) = acquire
                match! f rIn ct with
                | Ok rOut ->
                    return Ok(rOut, fun () ->
                        rOut.Dispose()
                        task { () })
                | Error e -> return Error e
            } }

    let map (f: 'ROut1 -> 'ROut2) (layer: Layer<'RIn, 'E, 'ROut1>) : Layer<'RIn, 'E, 'ROut2> =
        { Build = fun rIn ct ->
            task {
                match! buildShared layer rIn ct with
                | Ok(rOut, release) ->
                    // If f throws, release what was built before rethrowing.
                    match! attempt (fun () -> Task.FromResult(f rOut)) with
                    | Choice1Of2 mapped -> return Ok(mapped, release)
                    | Choice2Of2 ex -> return! releaseAndRethrow ex release
                | Error e -> return Error e
            } }

    let mapError (f: 'E1 -> 'E2) (layer: Layer<'RIn, 'E1, 'ROut>) : Layer<'RIn, 'E2, 'ROut> =
        { Build = fun rIn ct ->
            task {
                match! buildShared layer rIn ct with
                | Ok(rOut, release) -> return Ok(rOut, release)
                | Error e -> return Error(f e)
            } }

    let compose (second: Layer<'RMid, 'E, 'ROut>) (first: Layer<'RIn, 'E, 'RMid>) : Layer<'RIn, 'E, 'ROut> =
        { Build = fun rIn ct ->
            task {
                match! buildShared first rIn ct with
                | Ok(rMid, release1) -> return! buildOnTop release1 (fun () -> buildShared second rMid ct) id
                | Error e -> return Error e
            } }

    let merge
        (layer1: Layer<'RIn, 'E, 'R1>)
        (layer2: Layer<'RIn, 'E, 'R2>)
        : Layer<'RIn, 'E, 'R1 * 'R2> =
        { Build = fun rIn ct ->
            task {
                match! buildShared layer1 rIn ct with
                | Ok(r1, release1) -> return! buildOnTop release1 (fun () -> buildShared layer2 rIn ct) (fun r2 -> (r1, r2))
                | Error e -> return Error e
            } }

    /// Builds the layer. Like Effect.run, the build runs without the caller's
    /// SynchronizationContext or TaskScheduler.
    let build (layer: Layer<unit, 'E, 'ROut>) : Task<Result<'ROut * (unit -> Task<unit>), 'E>> =
        Effect(fun () ct -> inNewBuild (fun () -> buildShared layer () ct)) |> Effect.run ()

    /// build, with a token that cancels the build.
    let buildWithCancellation
        (layer: Layer<unit, 'E, 'ROut>)
        (ct: CancellationToken)
        : Task<Result<'ROut * (unit -> Task<unit>), 'E>> =
        Effect(fun () ct -> inNewBuild (fun () -> buildShared layer () ct)) |> Effect.runWithCancellation () ct

    /// Builds the layer, runs eff with it, and always releases it, with the rules of
    /// Effect.ensuring: the release runs after a success, a typed error, a defect or
    /// cancellation, and the original exception propagates unwrapped. Like Effect.run, it all
    /// runs without the caller's SynchronizationContext or TaskScheduler.
    let buildAndRunWithCancellation
        (layer: Layer<unit, 'E, 'R>)
        (ct: CancellationToken)
        (eff: Effect<'R, 'E, 'A>)
        : Task<Result<'A, 'E>> =
        Effect(fun () ct ->
            task {
                match! inNewBuild (fun () -> buildShared layer () ct) with
                | Ok(env, release) ->
                    let (Effect program) = eff |> Effect.provide env |> Effect.ensuring (Effect.fromTask release)
                    return! program () ct
                | Error e -> return Error e
            })
        |> Effect.runWithCancellation () ct

    let buildAndRun (layer: Layer<unit, 'E, 'R>) (eff: Effect<'R, 'E, 'A>) : Task<Result<'A, 'E>> =
        buildAndRunWithCancellation layer CancellationToken.None eff
