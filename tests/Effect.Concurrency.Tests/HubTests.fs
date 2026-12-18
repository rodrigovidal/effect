module Eff.Tests.HubTests

open System
open System.Threading
open System.Threading.Tasks
open Xunit
open Eff

let private run (eff: Effect<unit, string, 'A>) =
    task {
        match! Effect.run () eff with
        | Ok a -> return a
        | Error e -> return failwith e
    }

[<Fact>]
let ``every subscriber gets every item, in order`` () =
    task {
        let! hub = run (Hub.bounded<unit, string, int> 16)

        let! received =
            Effect.scoped (fun scope -> effect {
                let! a = Hub.subscribe scope hub
                let! b = Hub.subscribe scope hub

                for i in 1..5 do
                    do! Hub.publish i hub

                let! fromA = Effect.forEach [ 1..5 ] (fun _ -> Subscription.take a)
                let! fromB = Effect.forEach [ 1..5 ] (fun _ -> Subscription.take b)
                return fromA, fromB
            })
            |> run

        Assert.Equal(([ 1..5 ], [ 1..5 ]), received)
        Assert.Equal(0, hub.SubscriberCount)
    }

[<Fact>]
let ``items published before subscribing are not seen`` () =
    task {
        let! hub = run (Hub.unbounded<unit, string, int> ())
        do! run (Hub.publish 1 hub)

        let! seen =
            Effect.scoped (fun scope -> effect {
                let! s = Hub.subscribe scope hub
                do! Hub.publish 2 hub
                let! first = Subscription.take s
                let! next = Subscription.poll s
                return first, next
            })
            |> run

        Assert.Equal((2, None), seen)
    }

[<Fact>]
let ``a bounded hub makes publish wait for the slowest subscriber`` () =
    task {
        let! hub = run (Hub.bounded<unit, string, int> 1)

        let! result =
            Effect.scoped (fun scope -> effect {
                let! s = Hub.subscribe scope hub
                do! Hub.publish 1 hub
                let second = Effect.run () (Hub.publish 2 hub: Effect<unit, string, unit>)
                do! Effect.fromTask (fun () -> task { do! Task.Delay 30 })
                let waited = not second.IsCompleted
                let! one = Subscription.take s
                do! Effect.fromTask (fun () -> task { let! _ = second in () })
                let! two = Subscription.take s
                return waited, one, two
            })
            |> run

        Assert.Equal((true, 1, 2), result)
    }

[<Fact>]
let ``a publish waiting for a subscriber that leaves completes`` () =
    task {
        let! hub = run (Hub.bounded<unit, string, int> 1)
        let leave = TaskCompletionSource<unit>()

        let subscriber: Task<Result<unit, string>> =
            Effect.scoped (fun scope -> effect {
                let! _ = Hub.subscribe scope hub
                do! Effect.fromTask (fun () -> leave.Task)
            })
            |> Effect.run ()

        while hub.SubscriberCount = 0 do
            do! Task.Delay 1

        do! run (Hub.publish 1 hub)
        let blocked = Effect.run () (Hub.publish 2 hub: Effect<unit, string, unit>)
        leave.SetResult(())
        let! _ = subscriber
        let! result = blocked.WaitAsync(TimeSpan.FromSeconds 5.0)
        Assert.Equal(Ok(), result)
        Assert.Equal(0, hub.SubscriberCount)
    }

[<Fact>]
let ``Stream.fromHub subscribes while it runs`` () =
    task {
        let! hub = run (Hub.unbounded<unit, string, int> ())
        let consumer = Stream.fromHub hub |> Stream.take 3 |> Stream.runCollect |> Effect.run ()

        while hub.SubscriberCount = 0 do
            do! Task.Delay 1

        for i in 1..5 do
            do! run (Hub.publish i hub)

        let! result = consumer
        Assert.Equal((Ok [ 1; 2; 3 ]: Result<int list, string>), result)
        Assert.Equal(0, hub.SubscriberCount)
    }
