module FeedAggregator.App

open System
open System.Net.Http
open Fire
open Eff
open Eff.Platform

// ── Domain ──────────────────────────────────────────────────────

type FeedItem =
    { Source: string
      Title: string
      FetchedAt: DateTimeOffset }

type FeedError =
    | FetchFailed of source: string * message: string

// ── Feed sources ────────────────────────────────────────────────

type FeedSource = { Name: string; Url: string }

let defaultSources =
    [ { Name = "HN"; Url = "https://hacker-news.firebaseio.com/v0/topstories.json" }
      { Name = "GitHub"; Url = "https://api.github.com/events" }
      { Name = "Reddit"; Url = "https://www.reddit.com/r/fsharp.json" } ]

// ── Fetch a single feed as a Stream ─────────────────────────────

let fetchFeed (client: IHttpClient) (source: FeedSource) : Stream<unit, FeedError, FeedItem> =
    Stream.fromEffect (
        effect {
            // The response is ours to dispose once the body is read.
            use! response =
                client.Get source.Url
                |> Effect.mapError (fun e ->
                    FetchFailed(source.Name, $"{e}"))

            let! body =
                Http.getText response
                |> Effect.mapError (fun e ->
                    FetchFailed(source.Name, $"{e}"))

            // Extract a preview (first 100 chars) as the "title"
            let preview = if body.Length > 100 then body.[..99] + "..." else body

            return
                { Source = source.Name
                  Title = preview
                  FetchedAt = DateTimeOffset.UtcNow }
        })

// ── Aggregate: merge all feeds concurrently ─────────────────────

let fetchAllFeeds (client: IHttpClient) (sources: FeedSource list) : Effect<unit, FeedError, FeedItem list> =
    let streams = sources |> List.map (fetchFeed client)
    Stream.mergeAll streams
    |> Stream.runCollect

// ── Cached results using Ref ────────────────────────────────────

type Cache =
    { Items: Ref<FeedItem list>
      LastFetch: Ref<DateTimeOffset> }

let bootCache () : Cache =
    let items =
        Ref.make ([] : FeedItem list)
        |> Effect.run () |> fun t -> t.Result
        |> function Ok r -> r | Error _ -> failwith "unreachable"

    let lastFetch =
        Ref.make DateTimeOffset.MinValue
        |> Effect.run () |> fun t -> t.Result
        |> function Ok r -> r | Error _ -> failwith "unreachable"

    { Items = items; LastFetch = lastFetch }

let getCachedOrFetch (client: IHttpClient) (sources: FeedSource list) (cache: Cache) (maxAge: TimeSpan) =
    effect {
        let! lastFetch = Ref.get cache.LastFetch
        let age = DateTimeOffset.UtcNow - lastFetch

        if age < maxAge then
            return! Ref.get cache.Items
        else
            let! items =
                fetchAllFeeds client sources
                |> Effect.catchAll (fun _ ->
                    // On fetch error, return stale cache
                    Ref.get cache.Items)

            do! Ref.set items cache.Items
            do! Ref.set DateTimeOffset.UtcNow cache.LastFetch
            return items
    }

// ── Handlers ────────────────────────────────────────────────────

let create (httpClient: HttpClient) =

    let client = Http.fromHttpClient httpClient
    let cache = bootCache ()
    let maxAge = TimeSpan.FromSeconds 30.0

    let feedsHandler : Handler = fun _req -> task {
        let! result =
            getCachedOrFetch client defaultSources cache maxAge
            |> Effect.run ()

        match result with
        | Ok items ->
            return Response.json {| count = items.Length; items = items |}
        | Error(FetchFailed(source, msg)) ->
            return
                Response.json {| error = "fetch_failed"; source = source; message = msg |}
                |> Response.status 502
    }

    let refreshHandler : Handler = fun _req -> task {
        // Force cache invalidation
        let! _ = Ref.set DateTimeOffset.MinValue cache.LastFetch |> Effect.run ()

        let! result =
            getCachedOrFetch client defaultSources cache maxAge
            |> Effect.run ()

        match result with
        | Ok items ->
            return Response.json {| refreshed = true; count = items.Length; items = items |}
        | Error(FetchFailed(source, msg)) ->
            return
                Response.json {| error = "fetch_failed"; source = source; message = msg |}
                |> Response.status 502
    }

    let sourcesHandler : Handler = fun _req -> task {
        return Response.json defaultSources
    }

    let routes =
        Route.start
        |> Route.group "/api" (fun api ->
            api
            |> Route.get "/feeds" feedsHandler
            |> Route.post "/feeds/refresh" refreshHandler
            |> Route.get "/sources" sourcesHandler
        )

    let config =
        App.defaults
        |> App.port 3097
        |> App.middleware Log.toConsole

    (routes, config)
