module TodoApi.App

open System
open Flame
open Fire
open Eff

// ── Domain ──────────────────────────────────────────────────────

type Todo =
    { Id: int
      Title: string
      Completed: bool
      CreatedAt: DateTimeOffset }

type TodoError =
    | TodoNotFound of id: int
    | ValidationFailed of errors: string list

// ── Validation with Flame schemas ───────────────────────────────

let createTodoSchema = schema {
    let! title = Schema.required "title" Schema.string [ Schema.nonempty; Schema.maxLength 200; Schema.trim ]
    return {| Title = title |}
}

let updateTodoSchema = schema {
    let! title = Schema.optional "title" Schema.string "" [ Schema.nonempty; Schema.maxLength 200; Schema.trim ]
    let! completed = Schema.optional "completed" Schema.bool false []
    return {| Title = title; Completed = completed |}
}

// ── Store using Effect + Ref ────────────────────────────────────

type TodoStore =
    { Todos: Ref<Map<int, Todo>>
      NextId: Ref<int> }

let bootStore () : TodoStore =
    let todos =
        Ref.make (Map.empty<int, Todo>)
        |> Effect.run () |> fun t -> t.Result
        |> function Ok r -> r | Error _ -> failwith "unreachable"

    let nextId =
        Ref.make 1
        |> Effect.run () |> fun t -> t.Result
        |> function Ok r -> r | Error _ -> failwith "unreachable"

    { Todos = todos; NextId = nextId }

let addTodo (title: string) (store: TodoStore) : Effect<unit, TodoError, Todo> =
    effect {
        let! id = Ref.modify (fun n -> (n + 1, n)) store.NextId
        let todo = { Id = id; Title = title; Completed = false; CreatedAt = DateTimeOffset.UtcNow }
        do! Ref.update (Map.add id todo) store.Todos
        return todo
    }

let getTodo (id: int) (store: TodoStore) : Effect<unit, TodoError, Todo> =
    effect {
        let! todos = Ref.get store.Todos
        match todos |> Map.tryFind id with
        | Some todo -> return todo
        | None -> return! Effect.fail (TodoNotFound id)
    }

let listTodos (store: TodoStore) : Effect<unit, TodoError, Todo list> =
    effect {
        let! todos = Ref.get store.Todos
        return todos |> Map.values |> Seq.toList
    }

let updateTodo (id: int) (title: string) (completed: bool) (store: TodoStore) : Effect<unit, TodoError, Todo> =
    effect {
        let! todos = Ref.get store.Todos
        match todos |> Map.tryFind id with
        | Some existing ->
            let updated =
                { existing with
                    Title = if title <> "" then title else existing.Title
                    Completed = completed }
            do! Ref.update (Map.add id updated) store.Todos
            return updated
        | None -> return! Effect.fail (TodoNotFound id)
    }

let deleteTodo (id: int) (store: TodoStore) : Effect<unit, TodoError, unit> =
    effect {
        let! todos = Ref.get store.Todos
        if todos |> Map.containsKey id then
            do! Ref.update (Map.remove id) store.Todos
        else
            return! Effect.fail (TodoNotFound id)
    }

// ── Effect runner helper ────────────────────────────────────────

let private runEff (eff: Effect<unit, TodoError, Response>) = task {
    let! result = Effect.run () eff
    match result with
    | Ok response -> return response
    | Error(TodoNotFound id) ->
        return Response.json {| error = "not_found"; id = id |} |> Response.status 404
    | Error(ValidationFailed errors) ->
        return Response.json {| errors = errors |} |> Response.status 400
}

// ── Handlers ────────────────────────────────────────────────────

let create (store: TodoStore) =

    let listHandler : Handler = fun _req ->
        runEff (effect {
            let! todos = listTodos store
            return Response.json todos
        })

    let getHandler : Handler = fun req ->
        let id = int req.Params.["id"]
        runEff (effect {
            let! todo = getTodo id store
            return Response.json todo
        })

    let createHandler : Handler = fun req -> task {
        match! Schema.parse createTodoSchema req with
        | Ok input ->
            return! runEff (effect {
                let! todo = addTodo input.Title store
                return Response.json todo |> Response.status 201
            })
        | Error errors ->
            return Response.json {| errors = errors |} |> Response.status 400
    }

    let updateHandler : Handler = fun req -> task {
        let id = int req.Params.["id"]
        match! Schema.parse updateTodoSchema req with
        | Ok input ->
            return! runEff (effect {
                let! todo = updateTodo id input.Title input.Completed store
                return Response.json todo
            })
        | Error errors ->
            return Response.json {| errors = errors |} |> Response.status 400
    }

    let deleteHandler : Handler = fun req ->
        let id = int req.Params.["id"]
        runEff (effect {
            do! deleteTodo id store
            return Response.noContent
        })

    let routes =
        Route.start
        |> Route.group "/api/todos" (fun api ->
            api
            |> Route.get "/" listHandler
            |> Route.get "/:id" getHandler
            |> Route.post "/" createHandler
            |> Route.put "/:id" updateHandler
            |> Route.delete "/:id" deleteHandler
        )

    let config =
        App.defaults
        |> App.port 3098
        |> App.middleware Log.toConsole

    (routes, config)
