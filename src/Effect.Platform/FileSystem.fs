namespace Eff.Platform

open System
open System.IO
open Eff

type IFileSystem =
    abstract ReadAllText: path: string -> Effect<unit, FileSystemError, string>
    abstract ReadAllBytes: path: string -> Effect<unit, FileSystemError, byte array>
    abstract ReadLines: path: string -> Effect<unit, FileSystemError, string list>
    abstract WriteAllText: path: string * content: string -> Effect<unit, FileSystemError, unit>
    abstract WriteAllBytes: path: string * bytes: byte array -> Effect<unit, FileSystemError, unit>
    abstract AppendText: path: string * content: string -> Effect<unit, FileSystemError, unit>
    abstract Exists: path: string -> Effect<unit, FileSystemError, bool>
    abstract Delete: path: string -> Effect<unit, FileSystemError, unit>
    abstract Copy: source: string * dest: string -> Effect<unit, FileSystemError, unit>
    abstract Move: source: string * dest: string -> Effect<unit, FileSystemError, unit>
    abstract CreateDirectory: path: string -> Effect<unit, FileSystemError, unit>
    abstract ListFiles: path: string -> Effect<unit, FileSystemError, string list>
    abstract ListDirectories: path: string -> Effect<unit, FileSystemError, string list>

module FileSystem =

    let private wrapIO (f: unit -> 'A) : Result<'A, FileSystemError> =
        try
            Ok(f ())
        with
        | :? FileNotFoundException as ex -> Error(FileNotFound ex.FileName)
        | :? DirectoryNotFoundException as ex -> Error(DirectoryNotFound ex.Message)
        | :? UnauthorizedAccessException as ex -> Error(AccessDenied ex.Message)
        | :? PathTooLongException as ex -> Error(PathTooLong ex.Message)
        | :? IOException as ex -> Error(IOError ex.Message)

    let private wrapIOAsync (f: Threading.CancellationToken -> Threading.Tasks.Task<'A>) : Effect<unit, FileSystemError, 'A> =
        Effect(fun _ ct ->
            task {
                try
                    let! result = f ct
                    return Ok result
                with
                | :? FileNotFoundException as ex -> return Error(FileNotFound ex.FileName)
                | :? DirectoryNotFoundException as ex -> return Error(DirectoryNotFound ex.Message)
                | :? UnauthorizedAccessException as ex -> return Error(AccessDenied ex.Message)
                | :? PathTooLongException as ex -> return Error(PathTooLong ex.Message)
                | :? IOException as ex -> return Error(IOError ex.Message)
            })

    let live : IFileSystem =
        { new IFileSystem with
            member _.ReadAllText(path) =
                wrapIOAsync (fun ct -> File.ReadAllTextAsync(path, ct))

            member _.ReadAllBytes(path) =
                wrapIOAsync (fun ct -> File.ReadAllBytesAsync(path, ct))

            member _.ReadLines(path) =
                wrapIOAsync (fun ct ->
                    task {
                        let! lines = File.ReadAllLinesAsync(path, ct)
                        return lines |> Array.toList
                    })

            member _.WriteAllText(path, content) =
                wrapIOAsync (fun ct -> task { do! File.WriteAllTextAsync(path, content, ct) })

            member _.WriteAllBytes(path, bytes) =
                wrapIOAsync (fun ct -> task { do! File.WriteAllBytesAsync(path, bytes, ct) })

            member _.AppendText(path, content) =
                wrapIOAsync (fun ct -> task { do! File.AppendAllTextAsync(path, content, ct) })

            member _.Exists(path) =
                Effect(fun _ _ ->
                    task {
                        return Ok(File.Exists(path))
                    })

            member _.Delete(path) =
                Effect(fun _ _ ->
                    task {
                        return wrapIO (fun () -> File.Delete(path))
                    })

            member _.Copy(source, dest) =
                Effect(fun _ _ ->
                    task {
                        return wrapIO (fun () -> File.Copy(source, dest, true))
                    })

            member _.Move(source, dest) =
                Effect(fun _ _ ->
                    task {
                        return wrapIO (fun () -> File.Move(source, dest, true))
                    })

            member _.CreateDirectory(path) =
                Effect(fun _ _ ->
                    task {
                        return wrapIO (fun () -> Directory.CreateDirectory(path) |> ignore)
                    })

            member _.ListFiles(path) =
                Effect(fun _ _ ->
                    task {
                        return wrapIO (fun () ->
                            Directory.GetFiles(path) |> Array.toList)
                    })

            member _.ListDirectories(path) =
                Effect(fun _ _ ->
                    task {
                        return wrapIO (fun () ->
                            Directory.GetDirectories(path) |> Array.toList)
                    }) }

    let readAllText (path: string) (fs: IFileSystem) = fs.ReadAllText path
    let readAllBytes (path: string) (fs: IFileSystem) = fs.ReadAllBytes path
    let readLines (path: string) (fs: IFileSystem) = fs.ReadLines path
    let writeAllText (path: string) (content: string) (fs: IFileSystem) = fs.WriteAllText(path, content)
    let writeAllBytes (path: string) (bytes: byte array) (fs: IFileSystem) = fs.WriteAllBytes(path, bytes)
    let appendText (path: string) (content: string) (fs: IFileSystem) = fs.AppendText(path, content)
    let exists (path: string) (fs: IFileSystem) = fs.Exists path
    let delete (path: string) (fs: IFileSystem) = fs.Delete path
    let copy (source: string) (dest: string) (fs: IFileSystem) = fs.Copy(source, dest)
    let move (source: string) (dest: string) (fs: IFileSystem) = fs.Move(source, dest)
    let createDirectory (path: string) (fs: IFileSystem) = fs.CreateDirectory path
    let listFiles (path: string) (fs: IFileSystem) = fs.ListFiles path
    let listDirectories (path: string) (fs: IFileSystem) = fs.ListDirectories path
