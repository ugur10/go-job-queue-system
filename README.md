![Go Job Queue · Workers, retries and shutdown](docs/cover.png)

Run an in-memory worker pool using only the Go standard library.

**[Explore the queue →](queue/)** · [Example handlers](examples/example_jobs.go) · [License](LICENSE)

## Watch a job retry

Start the CLI with Go 1.25.2 or later.

```sh
go run .
```

The first job prints immediately. The second fails once, then retries with exponential backoff.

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
