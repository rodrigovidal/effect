namespace Eff

open System
open System.Collections.Generic
open System.Threading
open System.Threading.Tasks

/// Limits how many effects use something at once: each holds some permits while it runs.
/// Waiters are served in arrival order, so a request for many permits is not starved by a
/// stream of small ones (and, in turn, makes the requests behind it wait).
[<Sealed>]
type Semaphore private (permits: int) =
    let gate = obj ()
    let mutable available = permits
    let waiters = LinkedList<struct (int * TaskCompletionSource<unit>)>()

    /// Hands permits to the waiters at the head of the line. Runs under the lock, and completes
    /// the waiters there too: they resume asynchronously (RunContinuationsAsynchronously), and a
    /// waiter is granted and told in one step, so a cancellation can't slip in between.
    let grant () =
        let mutable go = true

        while go && waiters.Count > 0 do
            let struct (n, tcs) = waiters.First.Value

            if n <= available then
                available <- available - n
                waiters.RemoveFirst()
                tcs.TrySetResult(()) |> ignore
            else
                go <- false

    static member internal Create(permits: int) =
        if permits < 1 then
            raise (ArgumentOutOfRangeException(nameof permits, permits, "A semaphore needs at least one permit."))

        Semaphore(permits)

    /// The number of permits the semaphore was made with.
    member _.Permits = permits

    /// The permits free at this moment.
    member _.Available = lock gate (fun () -> available)

    member internal _.Acquire(n: int, ct: CancellationToken) : Task =
        if n < 1 || n > permits then
            raise (ArgumentOutOfRangeException(nameof n, n, $"Between 1 and {permits} permits can be acquired."))

        ct.ThrowIfCancellationRequested()

        let node =
            lock gate (fun () ->
                if waiters.Count = 0 && available >= n then
                    available <- available - n
                    null
                else
                    let tcs = TaskCompletionSource<unit>(TaskCreationOptions.RunContinuationsAsynchronously)
                    waiters.AddLast(struct (n, tcs)))

        if isNull node then
            Task.CompletedTask
        else
            let struct (_, tcs) = node.Value

            task {
                // A cancelled waiter leaves the line, which may let the ones behind it through.
                // One already granted keeps its permits: the caller releases them.
                use _ =
                    ct.Register(fun () ->
                        lock gate (fun () ->
                            // A waiter already granted is not in line any more, and keeps its permits.
                            if not (isNull node.List) then
                                waiters.Remove node
                                tcs.TrySetCanceled(ct) |> ignore
                                grant ()))

                do! tcs.Task
            }

    member internal _.Release(n: int) =
        lock gate (fun () ->
            available <- available + n
            grant ())

module Semaphore =

    /// A semaphore with the given number of permits (at least 1; fewer throws, a defect).
    let make<'R, 'E> (permits: int) : Effect<'R, 'E, Semaphore> =
        Effect(fun _ _ ->
            try
                Task.FromResult(Ok(Semaphore.Create permits))
            with ex ->
                Task.FromException<Result<Semaphore, 'E>>(ex))

    /// Runs eff holding n permits, waiting for them first. They are given back when eff ends,
    /// however it ends. Asking for fewer than 1 or more than the semaphore has throws (a defect).
    let withPermits (n: int) (semaphore: Semaphore) (Effect f: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> =
        Effect(fun r ct ->
            task {
                do! semaphore.Acquire(n, ct)

                try
                    return! f r ct
                finally
                    semaphore.Release n
            })

    /// Runs eff holding one permit; see withPermits.
    let withPermit (semaphore: Semaphore) (eff: Effect<'R, 'E, 'A>) : Effect<'R, 'E, 'A> = withPermits 1 semaphore eff

    /// The permits free at this moment.
    let available (semaphore: Semaphore) : Effect<'R, 'E, int> =
        Effect(fun _ _ -> Task.FromResult(Ok semaphore.Available))
