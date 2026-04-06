open System.Threading
open Fire

let store = TodoApi.App.bootStore ()
let (routes, config) = TodoApi.App.create store

printfn "Todo API running on http://localhost:3098"
printfn "  GET    /api/todos      — list todos"
printfn "  POST   /api/todos      — create todo"
printfn "  GET    /api/todos/:id  — get todo"
printfn "  PUT    /api/todos/:id  — update todo"
printfn "  DELETE /api/todos/:id  — delete todo"

App.run routes config CancellationToken.None
|> fun t -> t.GetAwaiter().GetResult()
