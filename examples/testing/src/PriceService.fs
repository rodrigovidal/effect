/// A small price service: the code under test. It fetches quotes from a provider, retries
/// transient failures with exponential backoff, gives up after a timeout, caches quotes for a
/// minute and can poll a symbol on a schedule. Every wait goes through Clock, so tests run it
/// on a TestClock without waiting for real.
module PriceWatch.PriceService

open System
open System.Collections.Concurrent
open Eff

type PriceError =
    /// The provider is down or overloaded: worth retrying.
    | ProviderUnavailable of reason: string
    /// The provider doesn't know the symbol: retrying won't help.
    | UnknownSymbol of symbol: string
    /// No answer within the deadline, retries included.
    | TimedOut of symbol: string

let isTransient =
    function
    | ProviderUnavailable _ -> true
    | UnknownSymbol _
    | TimedOut _ -> false

/// Where quotes come from. The method is generic in the environment, so a fetch binds inside
/// an effect { } with any environment.
type IQuoteProvider =
    abstract Fetch<'R> : symbol: string -> Effect<'R, PriceError, decimal>

type ILog =
    abstract Info: message: string -> unit

/// Quotes with the time they expire at.
type QuoteCache() =
    let entries = ConcurrentDictionary<string, decimal * DateTimeOffset>()

    member _.TryGet(symbol: string, now: DateTimeOffset) =
        match entries.TryGetValue symbol with
        | true, (price, expires) when now < expires -> Some price
        | _ -> None

    member _.Put(symbol: string, price: decimal, expires: DateTimeOffset) = entries[symbol] <- (price, expires)

/// What the service needs. Production code builds one from real services; tests build one
/// from fakes with an object expression.
type IPriceEnv =
    abstract Provider: IQuoteProvider
    abstract Log: ILog
    abstract Cache: QuoteCache

let cacheTtl = TimeSpan.FromMinutes 1.0
let deadline = TimeSpan.FromSeconds 2.0

/// Retries 3 times after a transient failure, waiting 100 ms, 200 ms, then 400 ms.
let retryPolicy =
    Schedule.exponentialN (TimeSpan.FromMilliseconds 100.0) 3 |> Schedule.whileInput isTransient

/// Fetches a quote, retrying transient failures.
let fetch (symbol: string) : Effect<IPriceEnv, PriceError, decimal> =
    effect {
        let! (env: IPriceEnv) = Effect.env
        return! env.Provider.Fetch symbol
    }
    |> EffectSchedule.retry retryPolicy

/// The cached quote while it's fresh; otherwise a fetch, retries included, that must finish
/// within the deadline.
let getPrice (symbol: string) : Effect<IPriceEnv, PriceError, decimal> =
    effect {
        let! (env: IPriceEnv) = Effect.env
        let! now = Clock.now

        match env.Cache.TryGet(symbol, now) with
        | Some price -> return price
        | None ->
            let! fetched = fetch symbol |> EffectConcurrency.timeout deadline

            match fetched with
            | Some price ->
                let! fetchedAt = Clock.now
                env.Cache.Put(symbol, price, fetchedAt + cacheTtl)
                env.Log.Info $"{symbol} = {price}"
                return price
            | None -> return! Effect.fail (TimedOut symbol)
    }

/// Reads the price now and then every interval, times more times; returns the last price.
let poll (symbol: string) (interval: TimeSpan) (times: int) : Effect<IPriceEnv, PriceError, decimal> =
    getPrice symbol |> EffectSchedule.repeat (Schedule.spacedN interval times)

/// Reads the price every interval until it fails or is interrupted.
let watch (symbol: string) (interval: TimeSpan) : Effect<IPriceEnv, PriceError, decimal> =
    getPrice symbol |> EffectSchedule.repeat (Schedule.spaced interval)
