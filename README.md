# Go Job Queue

Watch a worker recover from a failed job. One queue, two workers, just the Go standard library.

**[Explore the queue →](queue/)** · [Example handlers](examples/example_jobs.go) · [License](LICENSE)

[![CLI replay showing one job completed after two attempts and a 200 ms retry delay](docs/demo.gif)](examples/example_jobs.go)

## Run locally

With Go 1.25.2 or later, start the interactive shell.

```sh
go run . -log-level=error
```

Submit the sample job, then check the queue.

```text
submit occasionally_fail hello
status
```

The first attempt fails on purpose. The second completes the same job. Run `jobs` to inspect it, `help` for all commands or `exit` to stop. History lives in memory.

<details>
<summary>Logs and tests</summary>

```sh
go run . -log-format=json -log-level=debug submit print hello
go vet ./...
go test -count=1 ./...
```

Register new handlers in [main.go](main.go).

</details>
