namespace Eff

open System
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks

/// A FIFO queue safe for any number of concurrent producers and consumers, over
/// System.Threading.Channels. Bounded queues make producers wait when full (backpressure).
type Queue<'A> private (channel: Channel<'A>, capacity: int) =

    static member internal CreateBounded(cap: int) =
        let opts = BoundedChannelOptions(cap, FullMode = BoundedChannelFullMode.Wait)
        Queue<'A>(Channel.CreateBounded<'A>(opts), cap)

    static member internal CreateUnbounded() =
        Queue<'A>(Channel.CreateUnbounded<'A>(), Int32.MaxValue)

    member internal _.Channel = channel
    /// The most items the queue holds; Int32.MaxValue for an unbounded queue.
    member _.Capacity = capacity

module Queue =

    /// A queue holding at most capacity items: put waits while it is full. A capacity below 1
    /// throws (a defect).
    let bounded<'R, 'E, 'A> (capacity: int) : Effect<'R, 'E, Queue<'A>> =
        Effect(fun _ _ ->
            task {
                return (Ok(Queue<'A>.CreateBounded(capacity)): Result<Queue<'A>, 'E>)
            })

    /// A queue with no limit: put never waits.
    let unbounded<'R, 'E, 'A> () : Effect<'R, 'E, Queue<'A>> =
        Effect(fun _ _ ->
            task {
                return (Ok(Queue<'A>.CreateUnbounded()): Result<Queue<'A>, 'E>)
            })

    /// Adds item if there is room right now: true if it was added, false if the queue was full.
    /// Never waits.
    let offer (item: 'A) (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ -> CompletedTasks<'E>.Bool(queue.Channel.Writer.TryWrite(item)))

    /// Adds item, waiting for room while the queue is full. Cancelling the wait leaves the queue
    /// unchanged.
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

    /// Removes the oldest item, waiting for one while the queue is empty. Each item goes to
    /// exactly one taker; cancelling the wait takes nothing.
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

    /// Removes the oldest item if there is one right now. Never waits.
    let poll (queue: Queue<'A>) : Effect<'R, 'E, 'A option> =
        Effect(fun _ _ ->
            match queue.Channel.Reader.TryRead() with
            | true, item -> Task.FromResult(Ok(Some item))
            | false, _ -> Task.FromResult(Ok None))

    /// The number of items in the queue at this moment.
    let size (queue: Queue<'A>) : Effect<'R, 'E, int> =
        Effect(fun _ _ -> Task.FromResult(Ok queue.Channel.Reader.Count))

    /// Whether the queue holds no items at this moment.
    let isEmpty (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ -> CompletedTasks<'E>.Bool(queue.Channel.Reader.Count = 0))

    /// Whether the queue is at capacity at this moment (never true for an unbounded queue).
    let isFull (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ -> CompletedTasks<'E>.Bool(queue.Channel.Reader.Count >= queue.Capacity))
