namespace Eff

open System
open System.Collections.Generic
open System.Threading
open System.Threading.Channels
open System.Threading.Tasks

/// One subscriber's view of a Hub: the items published since it subscribed, in order.
[<Sealed>]
type Subscription<'A> internal (channel: Channel<'A>, unsubscribe: unit -> unit) =
    member internal _.Reader = channel.Reader
    member internal _.Unsubscribe() = unsubscribe ()

/// Broadcasts each published item to every current subscriber. Every subscriber sees the items
/// in the same order. A bounded hub gives each subscriber a buffer of that size, and publish
/// waits while any subscriber's buffer is full (backpressure); an unbounded hub never waits.
[<Sealed>]
type Hub<'A> private (capacity: int option) =
    let gate = obj ()
    let subscribers = HashSet<Channel<'A>>(HashIdentity.Reference)
    // Publishes one at a time, so every subscriber gets the items in the same order.
    let publishing = new SemaphoreSlim(1, 1)

    static member internal Create(capacity: int option) =
        match capacity with
        | Some c when c < 1 -> raise (ArgumentOutOfRangeException(nameof capacity, c, "A hub needs a capacity of at least 1."))
        | _ -> Hub<'A>(capacity)

    member internal _.Subscribe() : Subscription<'A> =
        let channel =
            match capacity with
            | Some c -> Channel.CreateBounded<'A>(BoundedChannelOptions(c, FullMode = BoundedChannelFullMode.Wait))
            | None -> Channel.CreateUnbounded<'A>()

        lock gate (fun () -> subscribers.Add channel |> ignore)

        Subscription(
            channel,
            fun () ->
                lock gate (fun () -> subscribers.Remove channel |> ignore)
                // Wakes a publish waiting for room in this subscriber's buffer.
                channel.Writer.TryComplete() |> ignore
        )

    member internal _.Publish(item: 'A, ct: CancellationToken) : Task =
        task {
            do! publishing.WaitAsync(ct)

            try
                let targets = lock gate (fun () -> Array.ofSeq subscribers)

                for channel in targets do
                    if not (channel.Writer.TryWrite item) then
                        try
                            do! channel.Writer.WriteAsync(item, ct)
                        with :? ChannelClosedException ->
                            // It unsubscribed meanwhile.
                            ()
            finally
                publishing.Release() |> ignore
        }

    /// The number of subscribers at this moment.
    member _.SubscriberCount = lock gate (fun () -> subscribers.Count)

module Hub =

    /// A hub giving each subscriber a buffer of capacity items (at least 1; fewer throws, a
    /// defect). publish waits while a subscriber's buffer is full.
    let bounded<'R, 'E, 'A> (capacity: int) : Effect<'R, 'E, Hub<'A>> =
        Effect(fun _ _ ->
            try
                Task.FromResult(Ok(Hub<'A>.Create(Some capacity)))
            with ex ->
                Task.FromException<Result<Hub<'A>, 'E>>(ex))

    /// A hub whose subscribers buffer without limit: publish never waits.
    let unbounded<'R, 'E, 'A> () : Effect<'R, 'E, Hub<'A>> =
        Effect(fun _ _ -> Task.FromResult(Ok(Hub<'A>.Create None)))

    /// Sends item to every current subscriber; nobody subscribed means nobody gets it.
    /// Cancelled while waiting for room, some subscribers may have got the item and others not.
    /// Publishes happen one at a time, so a subscriber that publishes to the same bounded hub
    /// while its own buffer is full deadlocks: it waits for itself.
    let publish (item: 'A) (hub: Hub<'A>) : Effect<'R, 'E, unit> =
        Effect(fun _ ct ->
            task {
                do! hub.Publish(item, ct)
                return (Ok(): Result<unit, 'E>)
            })

    /// Subscribes for as long as scope is open: the subscription gets every item published from
    /// now on, and stops getting them when the scope closes.
    let subscribe (scope: Scope<'R, 'E>) (hub: Hub<'A>) : Effect<'R, 'E, Subscription<'A>> =
        Scope.acquireRelease
            (Effect(fun _ _ -> Task.FromResult(Ok(hub.Subscribe()))))
            (fun subscription ->
                Effect(fun _ _ ->
                    subscription.Unsubscribe()
                    Task.FromResult(Ok())))
            scope

    /// The number of subscribers at this moment.
    let subscriberCount (hub: Hub<'A>) : Effect<'R, 'E, int> =
        Effect(fun _ _ -> Task.FromResult(Ok hub.SubscriberCount))

module Subscription =

    /// The next item, waiting for one. After the subscription ended (its scope closed) and its
    /// buffer is empty, throws ChannelClosedException (a defect).
    let take (subscription: Subscription<'A>) : Effect<'R, 'E, 'A> =
        Effect(fun _ ct ->
            match subscription.Reader.TryRead() with
            | true, item -> Task.FromResult(Ok item)
            | false, _ ->
                task {
                    let! item = subscription.Reader.ReadAsync(ct)
                    return (Ok item: Result<'A, 'E>)
                })

    /// The next item if there is one right now. Never waits.
    let poll (subscription: Subscription<'A>) : Effect<'R, 'E, 'A option> =
        Effect(fun _ _ ->
            match subscription.Reader.TryRead() with
            | true, item -> Task.FromResult(Ok(Some item))
            | false, _ -> Task.FromResult(Ok None))
