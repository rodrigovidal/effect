open System.Threading
open Fire

let svc = UrlShortener.App.boot ()
let (routes, config) = UrlShortener.App.create svc

printfn "URL Shortener running on http://localhost:3099"
printfn "  POST /api/shorten  — create short URL"
printfn "  GET  /api/stats    — list all URLs with hit counts"
printfn "  GET  /:code        — redirect to original URL"

App.run routes config CancellationToken.None
|> fun t -> t.GetAwaiter().GetResult()
