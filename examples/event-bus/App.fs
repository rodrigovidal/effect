module EventBus.App

open System
open Eff

// A console tour of in-process pub/sub and fan-out:
//   1. Hub + scoped subscriptions: subscribers come and go with their scope
//   2. Stream.fromHub: subscribers as streams, with stream operators
//   3. Stream.partition + Stream.broadcast: one order stream, split and fanned out

type OrderEvent =
    | OrderPlaced of orderId: int * amount: decimal
    | PaymentFailed of orderId: int * reason: string
    | OrderShipped of orderId: int
    | ShopClosed

type BusError = BusError of string

let show (event: OrderEvent) =
    match event with
    | OrderPlaced(id, amount) -> $"OrderPlaced #{id} ({amount:F2})"
    | PaymentFailed(id, reason) -> $"PaymentFailed #{id} ({reason})"
    | OrderShipped id -> $"OrderShipped #{id}"
    | ShopClosed -> "ShopClosed"

let log (msg: string) = printfn "  %s" msg

let listOf (items: 'A list) = "[" + String.Join("; ", items) + "]"

let countSubscribers (label: string) (hub: Hub<OrderEvent>) : Effect<unit, BusError, unit> =
    effect {
        let! count = Hub.subscriberCount hub
        log $"subscribers: {count}  ({label})"
    }

// ── 1. Scoped subscriptions ─────────────────────────────────────

let scopedSubscriptions: Effect<unit, BusError, unit> =
    effect {
        let! hub = Hub.unbounded ()
        do! countSubscribers "nobody yet" hub

        do!
            Effect.scoped (fun scope ->
                effect {
                    let! audit = Hub.subscribe scope hub
                    do! countSubscribers "audit subscribed" hub

                    // A subscriber that only lives for one step: its scope closes right after.
                    do!
                        Effect.scoped (fun inner ->
                            effect {
                                let! email = Hub.subscribe inner hub
                                do! countSubscribers "email subscribed" hub
                                do! Hub.publish (PaymentFailed(1, "card declined")) hub
                                let! event = Subscription.take email
                                log $"email   got {show event}"
                            })

                    do! countSubscribers "email's scope closed" hub
                    do! Hub.publish (OrderShipped 2) hub

                    // audit was there for both events; email only for the first.
                    let! first = Subscription.take audit
                    let! second = Subscription.take audit
                    log $"audit   got {show first}, then {show second}"
                })

        do! countSubscribers "audit's scope closed" hub
    }

// ── 2. Subscribers as streams ───────────────────────────────────

/// Stream.fromHub subscribes when the stream starts: wait for every consumer before publishing.
let rec waitForSubscribers (n: int) (hub: Hub<OrderEvent>) : Effect<unit, BusError, unit> =
    effect {
        let! count = Hub.subscriberCount hub

        if count < n then
            do! Effect.sleep 5
            return! waitForSubscribers n hub
        else
            return ()
    }

/// Every event until the shop closes.
let untilClosed (hub: Hub<OrderEvent>) : Stream<unit, BusError, OrderEvent> =
    Stream.fromHub hub |> Stream.takeWhile (fun e -> e <> ShopClosed)

let streamSubscribers: Effect<unit, BusError, unit> =
    effect {
        let! hub = Hub.bounded 16

        // Alerts: only the failed payments.
        let! alerts =
            untilClosed hub
            |> Stream.choose (function
                | PaymentFailed(id, reason) -> Some $"order #{id}: {reason}"
                | _ -> None)
            |> Stream.runCollect
            |> EffectConcurrency.forkEffect

        // Revenue: a running total of the orders placed.
        let! revenue =
            untilClosed hub
            |> Stream.choose (function
                | OrderPlaced(_, amount) -> Some amount
                | _ -> None)
            |> Stream.scan 0m (+)
            |> Stream.runCollect
            |> EffectConcurrency.forkEffect

        do! waitForSubscribers 2 hub
        do! countSubscribers "both streams running" hub

        for event in
            [ OrderPlaced(10, 25m); OrderPlaced(11, 40m); PaymentFailed(11, "insufficient funds")
              OrderPlaced(12, 15m); OrderShipped 10; PaymentFailed(12, "card expired"); ShopClosed ] do
            do! Hub.publish event hub

        let! alertLines = Fiber.join alerts
        let! totals = Fiber.join revenue

        for line in alertLines do
            log $"alert   {line}"

        log $"revenue running total: {listOf totals}"
        do! countSubscribers "both streams ended" hub
    }

// ── 3. Split and fan out an order stream ────────────────────────

type Order = { Id: int; Customer: string; Amount: decimal }

let incoming: Stream<unit, BusError, Order> =
    Stream.fromList
        [ { Id = 1; Customer = "ana"; Amount = 30m }
          { Id = 2; Customer = ""; Amount = 12m }
          { Id = 3; Customer = "bruno"; Amount = 55m }
          { Id = 4; Customer = "carla"; Amount = -5m }
          { Id = 5; Customer = "davi"; Amount = 20m } ]

let isValid (order: Order) = order.Customer <> "" && order.Amount > 0m

let fanOut: Effect<unit, BusError, unit> =
    Effect.scoped (fun scope ->
        effect {
            // The orders run once; valid ones go one way, invalid ones the other.
            let! valid, invalid = incoming |> Stream.partition isValid 4 scope

            // Every valid order goes to both the audit log and analytics.
            let! branches = valid |> Stream.broadcast 2 4 scope
            let audit, analytics = branches[0], branches[1]

            // Run every branch at the same time: the upstream goes at the pace of the slowest.
            let! (logged, rejected), total =
                EffectConcurrency.zipPar
                    (EffectConcurrency.zipPar
                        (audit |> Stream.map (fun o -> $"#{o.Id} {o.Customer}") |> Stream.runCollect)
                        (invalid |> Stream.map (fun o -> $"#{o.Id}") |> Stream.runCollect))
                    (analytics |> Stream.runFold 0m (fun sum o -> sum + o.Amount))

            log $"audit     logged   {listOf logged}"
            log $"analytics total    {total:F2}"
            log $"rejected           {listOf rejected}"
        })

// ── Run all three ───────────────────────────────────────────────

let runAll () =
    task {
        printfn "1. Scoped subscriptions (Hub.subscribe in Effect.scoped)"
        let! r1 = scopedSubscriptions |> Effect.run ()
        printfn "  -> %A\n" r1

        printfn "2. Subscribers as streams (Stream.fromHub + choose/scan)"
        let! r2 = streamSubscribers |> Effect.run ()
        printfn "  -> %A\n" r2

        printfn "3. Split and fan out (Stream.partition + Stream.broadcast)"
        let! r3 = fanOut |> Effect.run ()
        printfn "  -> %A" r3
    }
