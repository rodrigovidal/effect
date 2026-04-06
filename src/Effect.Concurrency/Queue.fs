namespace EffectFs

open System
open System.Threading
open System.Threading.Tasks

type Queue<'A> private (capacity: int) =
    let buffer = System.Collections.Generic.Queue<'A>(min capacity 16)
    let lock = new SemaphoreSlim(1, 1)
    let itemAvailable = new SemaphoreSlim(0, capacity)
    let spaceAvailable = new SemaphoreSlim(capacity, capacity)

    static member internal CreateBounded(cap) = Queue<'A>(cap)

    static member internal CreateUnbounded() =
        Queue<'A>(Int32.MaxValue)

    member internal _.Buffer = buffer
    member internal _.Lock = lock
    member internal _.ItemAvailable = itemAvailable
    member internal _.SpaceAvailable = spaceAvailable
    member _.Capacity = capacity

    member internal _.AcquireLockAfterSignal(signal: SemaphoreSlim, ?ct: CancellationToken) =
        let token = defaultArg ct CancellationToken.None
        task {
            try
                do! lock.WaitAsync(token)
            with ex ->
                signal.Release() |> ignore
                raise ex
        }

    interface IDisposable with
        member _.Dispose() =
            lock.Dispose()
            itemAvailable.Dispose()
            spaceAvailable.Dispose()

module Queue =

    let bounded<'R, 'E, 'A> (capacity: int) : Effect<'R, 'E, Queue<'A>> =
        Effect(fun _ _ ->
            task {
                return (Ok(Queue<'A>.CreateBounded(capacity)): Result<Queue<'A>, 'E>)
            })

    let unbounded<'R, 'E, 'A> () : Effect<'R, 'E, Queue<'A>> =
        Effect(fun _ _ ->
            task {
                return (Ok(Queue<'A>.CreateUnbounded()): Result<Queue<'A>, 'E>)
            })

    let offer (item: 'A) (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ ->
            task {
                if queue.SpaceAvailable.Wait(0) then
                    do! queue.AcquireLockAfterSignal(queue.SpaceAvailable)
                    try
                        queue.Buffer.Enqueue(item)
                    finally
                        queue.Lock.Release() |> ignore
                    queue.ItemAvailable.Release() |> ignore
                    return (Ok true: Result<bool, 'E>)
                else
                    return (Ok false: Result<bool, 'E>)
            })

    let put (item: 'A) (queue: Queue<'A>) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            task {
                do! queue.SpaceAvailable.WaitAsync(ct)
                do! queue.AcquireLockAfterSignal(queue.SpaceAvailable, ct)
                try
                    queue.Buffer.Enqueue(item)
                finally
                    queue.Lock.Release() |> ignore
                queue.ItemAvailable.Release() |> ignore
                return (Ok(): Result<unit, 'E>)
            })

    let take (queue: Queue<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ ct ->
            task {
                do! queue.ItemAvailable.WaitAsync(ct)
                do! queue.AcquireLockAfterSignal(queue.ItemAvailable, ct)
                let item =
                    try
                        queue.Buffer.Dequeue()
                    finally
                        queue.Lock.Release() |> ignore
                queue.SpaceAvailable.Release() |> ignore
                return (Ok item: Result<'A, 'E>)
            })

    let poll (queue: Queue<'A>) : Effect<'R, 'E, 'A option> =
        Effect(fun _ _ ->
            task {
                if queue.ItemAvailable.Wait(0) then
                    do! queue.AcquireLockAfterSignal(queue.ItemAvailable)
                    let item =
                        try
                            queue.Buffer.Dequeue()
                        finally
                            queue.Lock.Release() |> ignore
                    queue.SpaceAvailable.Release() |> ignore
                    return (Ok(Some item): Result<'A option, 'E>)
                else
                    return (Ok None: Result<'A option, 'E>)
            })

    let size (queue: Queue<'A>) : Effect<'R, 'E, int> =
        Effect(fun _ _ ->
            task {
                do! queue.Lock.WaitAsync()
                try
                    return (Ok queue.Buffer.Count: Result<int, 'E>)
                finally
                    queue.Lock.Release() |> ignore
            })

    let isEmpty (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ ->
            task {
                do! queue.Lock.WaitAsync()
                try
                    return (Ok(queue.Buffer.Count = 0): Result<bool, 'E>)
                finally
                    queue.Lock.Release() |> ignore
            })

    let isFull (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ ->
            task {
                do! queue.Lock.WaitAsync()
                try
                    return (Ok(queue.Buffer.Count >= queue.Capacity): Result<bool, 'E>)
                finally
                    queue.Lock.Release() |> ignore
            })
