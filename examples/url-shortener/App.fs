module UrlShortener.App

open System
open System.Collections.Concurrent
open Flame
open Fire
open Eff

// ── Types ───────────────────────────────────────────────────────

type ShortUrl =
    { Code: string
      Url: string
      CreatedAt: DateTimeOffset }

type UrlStats =
    { Code: string
      Url: string
      Hits: int
      CreatedAt: DateTimeOffset }

type AppError =
    | UrlNotFound of code: string
    | InvalidUrl of url: string

let createUrlSchema = schema {
    let! url = Schema.required "url" Schema.string [ Schema.nonempty; Schema.url; Schema.trim ]
    return {| Url = url |}
}

// ── Short code generator ────────────────────────────────────────

let private chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

let generateCode () =
    String [| for _ in 1..7 -> chars.[Random.Shared.Next(chars.Length)] |]

// ── Effect-powered services ─────────────────────────────────────

// Ref<Map> for hit counters — atomic, thread-safe via Effect.Concurrency
// Queue for async analytics events — background processing via fibers

type HitEvent = { Code: string; Timestamp: DateTimeOffset }

type Services =
    { Store: ConcurrentDictionary<string, ShortUrl>
      HitCounters: Ref<Map<string, int>>
      EventQueue: Queue<HitEvent> }

let boot () : Services =
    let store = ConcurrentDictionary<string, ShortUrl>()

    let counters =
        Ref.make (Map.empty<string, int>)
        |> Effect.run ()
        |> fun t -> t.Result
        |> function Ok r -> r | Error _ -> failwith "unreachable"

    let queue =
        Queue.unbounded<unit, string, HitEvent> ()
        |> Effect.run ()
        |> fun t -> t.Result
        |> function Ok q -> q | Error _ -> failwith "unreachable"

    // Background fiber: drains queue and updates counters
    let processor =
        effect {
            while true do
                let! event = Queue.take queue
                do! Ref.update (fun m ->
                    let count = m |> Map.tryFind event.Code |> Option.defaultValue 0
                    m |> Map.add event.Code (count + 1)) counters
        }

    EffectConcurrency.fork () processor
    |> Effect.run ()
    |> fun t -> t.Result
    |> ignore

    { Store = store; HitCounters = counters; EventQueue = queue }

// ── Handlers ────────────────────────────────────────────────────

let create (svc: Services) =

    let shortenUrl : Handler = fun req -> task {
        match! Schema.parse createUrlSchema req with
        | Ok input ->
            let code = generateCode ()
            let entry = { Code = code; Url = input.Url; CreatedAt = DateTimeOffset.UtcNow }
            svc.Store.[code] <- entry
            return
                Response.json {| code = code; shortUrl = $"/{code}"; originalUrl = input.Url |}
                |> Response.status 201
        | Error errors ->
            return Response.json {| errors = errors |} |> Response.status 400
    }

    let redirectToUrl : Handler = fun req -> task {
        let code = req.Params.["code"]
        match svc.Store.TryGetValue(code) with
        | true, entry ->
            // Record hit via Effect queue — fire and forget
            let! _ =
                Queue.put { Code = code; Timestamp = DateTimeOffset.UtcNow } svc.EventQueue
                |> Effect.run ()
            return Response.ok |> Response.redirect entry.Url 302
        | false, _ ->
            return Response.json {| error = "not found" |} |> Response.status 404
    }

    let getStats : Handler = fun _req -> task {
        let! hitsResult = Ref.get svc.HitCounters |> Effect.run ()
        let hits = match hitsResult with Ok m -> m | Error _ -> Map.empty

        let stats =
            svc.Store.Values
            |> Seq.map (fun u ->
                { Code = u.Code
                  Url = u.Url
                  Hits = hits |> Map.tryFind u.Code |> Option.defaultValue 0
                  CreatedAt = u.CreatedAt })
            |> Seq.toList

        return Response.json {| count = stats.Length; urls = stats |}
    }

    let getStatsForCode : Handler = fun req -> task {
        let code = req.Params.["code"]
        match svc.Store.TryGetValue(code) with
        | true, entry ->
            let! hitsResult = Ref.get svc.HitCounters |> Effect.run ()
            let hits =
                match hitsResult with
                | Ok m -> m |> Map.tryFind code |> Option.defaultValue 0
                | Error _ -> 0
            return Response.json
                { Code = entry.Code
                  Url = entry.Url
                  Hits = hits
                  CreatedAt = entry.CreatedAt }
        | false, _ ->
            return Response.json {| error = "not found" |} |> Response.status 404
    }

    let routes =
        Route.start
        |> Route.group "/api" (fun api ->
            api
            |> Route.post "/shorten" shortenUrl
            |> Route.get "/stats" getStats
            |> Route.get "/stats/:code" getStatsForCode
        )
        |> Route.get "/:code" redirectToUrl

    let config =
        App.defaults
        |> App.port 3099
        |> App.middleware Log.toConsole

    (routes, config)
