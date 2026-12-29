# Go Job Queue

An in-memory worker pool built with the Go standard library. Watch jobs run, retry with exponential backoff and shut down gracefully.

**[Explore the queue →](queue/)** · [Example handlers](examples/example_jobs.go) · [License](LICENSE)

## Watch a job retry

Start the interactive CLI with Go 1.25.2 or later.

```sh
go run .
```

Enter these commands to compare a regular job with one that fails on its first attempt.

```text
submit print hello
submit occasionally_fail hello
jobs
status
```

Use `help` for commands and `exit` to shut down. Job history lasts only for the current process.

<details>
<summary>Logs and tests</summary>

```sh
go run . -log-format=json -log-level=debug submit print hello
go vet ./...
go test -count=1 ./...
```

Register new handlers in [main.go](main.go).

</details>
