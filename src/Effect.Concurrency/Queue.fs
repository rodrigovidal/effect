namespace EffectFs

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
        Effect(fun _ _ ->
            task {
                let written = queue.Channel.Writer.TryWrite(item)
                return (Ok written: Result<bool, 'E>)
            })

    let put (item: 'A) (queue: Queue<'A>) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            task {
                do! queue.Channel.Writer.WriteAsync(item, ct)
                return (Ok(): Result<unit, 'E>)
            })

    let take (queue: Queue<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ ct ->
            task {
                let! item = queue.Channel.Reader.ReadAsync(ct)
                return (Ok item: Result<'A, 'E>)
            })

    let poll (queue: Queue<'A>) : Effect<'R, 'E, 'A option> =
        Effect(fun _ _ ->
            task {
                match queue.Channel.Reader.TryRead() with
                | true, item -> return (Ok(Some item): Result<'A option, 'E>)
                | false, _ -> return (Ok None: Result<'A option, 'E>)
            })

    let size (queue: Queue<'A>) : Effect<'R, 'E, int> =
        Effect(fun _ _ ->
            task {
                return (Ok(queue.Channel.Reader.Count): Result<int, 'E>)
            })

    let isEmpty (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ ->
            task {
                return (Ok(queue.Channel.Reader.Count = 0): Result<bool, 'E>)
            })

    let isFull (queue: Queue<'A>) : Effect<'R, 'E, bool> =
        Effect(fun _ _ ->
            task {
                let count = queue.Channel.Reader.Count
                return (Ok(count >= queue.Capacity): Result<bool, 'E>)
            })
