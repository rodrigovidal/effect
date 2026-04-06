open System.Net.Http
open System.Threading
open Fire

let httpClient = new HttpClient()
httpClient.DefaultRequestHeaders.Add("User-Agent", "Effect-FeedAggregator/0.1")

let (routes, config) = FeedAggregator.App.create httpClient

printfn "Feed Aggregator running on http://localhost:3097"
printfn "  GET  /api/feeds          — get aggregated feeds (cached 30s)"
printfn "  POST /api/feeds/refresh  — force refresh"
printfn "  GET  /api/sources        — list feed sources"

App.run routes config CancellationToken.None
|> fun t -> t.GetAwaiter().GetResult()
