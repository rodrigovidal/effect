open System
open System.Threading.Tasks
open Eff

// ── Domain ──────────────────────────────────────────────────────

type AppError =
    | UserNotFound of int
    | DbUnavailable of string

type User = { Id: int; Name: string; Email: string }

// ── Services (interfaces for DI) ────────────────────────────────

type ILogger =
    abstract Info: string -> unit
    abstract Error: string -> unit

type IUserRepo =
    abstract FindById: int -> Task<Result<User, AppError>>
    abstract Save: User -> Task<Result<unit, AppError>>

type IAppEnv =
    abstract Logger: ILogger
    abstract UserRepo: IUserRepo

// ── Service accessors ───────────────────────────────────────────

module Service =
    let logger = Effect.env<IAppEnv, AppError> |> Effect.map (fun e -> e.Logger)
    let userRepo = Effect.env<IAppEnv, AppError> |> Effect.map (fun e -> e.UserRepo)

// ── Business logic using Effect ─────────────────────────────────

let getUser (id: int) : Effect<IAppEnv, AppError, User> =
    effect {
        let! log = Service.logger
        let! repo = Service.userRepo
        log.Info $"Looking up user {id}..."
        let! user = Effect.fromTaskResult (fun () -> repo.FindById id)
        log.Info $"Found user: {user.Name}"
        return user
    }

let getUserWithRetry (id: int) : Effect<IAppEnv, AppError, User> =
    getUser id
    |> EffectSchedule.retry (Schedule.recurs 2)

let processUsers (ids: int list) : Effect<IAppEnv, AppError, string list> =
    effect {
        let! log = Service.logger
        log.Info $"Processing {ids.Length} users..."

        let! users =
            Effect.forEach ids (fun id ->
                getUser id
                |> Effect.catchAll (fun err ->
                    match err with
                    | UserNotFound uid ->
                        effect {
                            let! log = Service.logger
                            log.Error $"User {uid} not found, skipping"
                            return { Id = uid; Name = "Unknown"; Email = "" }
                        }
                    | other -> Effect.fail other))

        return users |> List.map (fun u -> u.Name)
    }

// ── Concurrency demo ───────────────────────────────────────────

let concurrencyDemo () : Effect<unit, AppError, unit> =
    effect {
        printfn "\n── Ref: shared counter ──"
        let! counter = Ref.make 0

        let increment =
            effect {
                for _ in 1..1000 do
                    do! Ref.update (fun n -> n + 1) counter
            }

        let! _ = EffectConcurrency.zipPar increment increment
        let! total = Ref.get counter
        printfn $"  Counter after 2x1000 increments: {total}"

        printfn "\n── Deferred: one-shot promise ──"
        let! promise = Deferred.make<unit, AppError, string> ()

        let producer =
            effect {
                do! Effect.sleep 100
                let! _ = Deferred.succeed "hello from producer" promise
                return ()
            }

        let! fiber = EffectConcurrency.fork () producer
        let! value = Deferred.await promise
        let! _ = Fiber.join fiber
        printfn $"  Deferred resolved: {value}"

        printfn "\n── Queue: producer/consumer ──"
        let! q = Queue.bounded<unit, AppError, int> 5

        let qProducer =
            effect {
                for i in 1..5 do
                    do! Queue.put i q
                    printfn $"    Produced: {i}"
            }

        let qConsumer =
            effect {
                for _ in 1..5 do
                    let! item = Queue.take q
                    printfn $"    Consumed: {item}"
            }

        let! _ = EffectConcurrency.zipPar qProducer qConsumer
        printfn "  Queue demo complete"

        printfn "\n── Timeout ──"

        let slow =
            effect {
                do! Effect.sleep 5000
                return "done"
            }

        let! result =
            slow
            |> EffectConcurrency.timeout (TimeSpan.FromMilliseconds 50.0)

        match result with
        | Some v -> printfn $"  Completed: {v}"
        | None -> printfn "  Timed out (as expected)"
    }

// ── Build the environment ───────────────────────────────────────

let buildEnv () : IAppEnv =
    let users =
        dict [
            1, { Id = 1; Name = "Alice"; Email = "alice@example.com" }
            2, { Id = 2; Name = "Bob"; Email = "bob@example.com" }
        ]

    let logger =
        { new ILogger with
            member _.Info msg = printfn $"  [INFO] {msg}"
            member _.Error msg = printfn $"  [ERROR] {msg}" }

    let repo =
        { new IUserRepo with
            member _.FindById id =
                match users.TryGetValue(id) with
                | true, user -> Task.FromResult(Ok user)
                | false, _ -> Task.FromResult(Error(UserNotFound id))

            member _.Save _ = Task.FromResult(Ok()) }

    { new IAppEnv with
        member _.Logger = logger
        member _.UserRepo = repo }

let appLayer = Layer.fromEffect (Effect.succeed (buildEnv ()))

// ── Main ────────────────────────────────────────────────────────

[<EntryPoint>]
let main _ =
    printfn "=== Effect Example ==="

    printfn "\n-- Single user lookup --"

    let result1 =
        getUser 1
        |> Layer.buildAndRun appLayer
        |> fun t -> t.Result

    match result1 with
    | Ok user -> printfn $"  Got: {user.Name} ({user.Email})"
    | Error e -> printfn $"  Error: {e}"

    printfn "\n-- User not found (with error handling) --"

    let result2 =
        getUser 999
        |> Effect.catchAll (fun err ->
            printfn $"  Caught: {err}"
            Effect.succeed { Id = 0; Name = "Default"; Email = "" })
        |> Layer.buildAndRun appLayer
        |> fun t -> t.Result

    match result2 with
    | Ok user -> printfn $"  Recovered with: {user.Name}"
    | Error e -> printfn $"  Error: {e}"

    printfn "\n-- Batch processing (with partial failure recovery) --"

    let result3 =
        processUsers [ 1; 999; 2 ]
        |> Layer.buildAndRun appLayer
        |> fun t -> t.Result

    match result3 with
    | Ok names -> printfn $"  Names: {names}"
    | Error e -> printfn $"  Error: {e}"

    printfn "\n-- Concurrency primitives --"

    concurrencyDemo ()
    |> Effect.run ()
    |> fun t -> t.Result
    |> ignore

    printfn "\n=== Done ==="
    0
