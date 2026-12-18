namespace Eff.Platform

open System

type HttpError =
    | RequestFailed of message: string * statusCode: int option
    | Timeout of url: string
    | ConnectionError of message: string

type FileSystemError =
    | FileNotFound of path: string
    | DirectoryNotFound of path: string
    | AccessDenied of path: string
    | PathTooLong of path: string
    | IOError of message: string

type ConsoleError =
    | ReadError of message: string
    | WriteError of message: string
