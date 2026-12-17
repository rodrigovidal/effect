namespace Eff

open System
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks

type Queue<'A> private (channel: Channel<'A>, capacity: int) =

    static member internal CreateBounded(cap: int) =
        let opts = BoundedChannelOptions(cap, FullMode = BoundedChannelFullMode.Wait)
        Queue<'A>(Channel.CreateBounded<'A>(opts), cap)

    static member internal CreateUnbounded() =
        Queue<'A>(Channel.CreateUnbounded<'A>(), Int32.MaxValue)

    member internal _.Channel = channel
    member _.Capacity = capacity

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
        Effect(fun _ _ -> CompletedTasks<'E>.Bool(queue.Channel.Writer.TryWrite(item)))

    let put (item: 'A) (queue: Queue<'A>) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            // Fast path: room in the queue, so the write completes without waiting.
            if not ct.IsCancellationRequested && queue.Channel.Writer.TryWrite(item) then
                CompletedTasks<'E>.Unit
            else
                task {
                    do! queue.Channel.Writer.WriteAsync(item, ct)
                    return (Ok(): Result<unit, 'E>)
                })

    let take (queue: Queue<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ ct ->
            // Fast path: an item is already there, so the read completes without waiting.
            match (if ct.IsCancellationRequested then (false, Unchecked.defaultof<'A>) else queue.Channel.Reader.TryRead()) with
            | true, item -> Task.FromResult(Ok item)
            | false, _ ->
                task {
                    let! item = queue.Channel.Reader.ReadAsync(ct)
                    return (Ok item: Result<'A, 'E>)
                })

    let poll (queue: Queue<'A>) : Effect<'R, 'E, 'A option> =
        Effect(fun _ _ ->
            match queue.Channel.Reader.TryRead() with
            | true, item -> Task.FromResult(Ok(Some item))
            | false, _ -> Task.FromResult(Ok None))

    let size (queue: Queue<'A>) : Effect<'R, 'E, int> =
        Effect(fun _ _ -> Task.FromResult(Ok queue.Channel.Reader.Count))

    let isEmpty (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ -> CompletedTasks<'E>.Bool(queue.Channel.Reader.Count = 0))

    let isFull (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ -> CompletedTasks<'E>.Bool(queue.Channel.Reader.Count >= queue.Capacity))
