# <img src="docs/mark.svg" width="34" height="34" align="center" alt="">  Go Job Queue

Replay a batch of Go jobs and see how much time each retry spent waiting.

**[Open Queue Replay →](https://queue-replay.welcomingjaguar34.chatgpt.site)** · [Offline ZIP](https://raw.githubusercontent.com/ugur10/go-job-queue-system/main/docs/Queue-Replay.zip) · [Queue source](queue/)

[![Selecting two jobs and scrubbing through a batch of twelve jobs recorded on three Go workers](docs/demo.gif)](https://queue-replay.welcomingjaguar34.chatgpt.site)

<details>
<summary>Run locally and inspect a trace</summary>

Use **Simulate workers and retries** to test a different worker count, failure rate or retry delay. Select a bar to inspect a job from a recorded run. The striped gaps in its detail view include backoff and queue time. Playback takes six seconds regardless of the run length.

For offline viewing, unzip the sample and open `Replay.html`. Use Go 1.25.2 or later to capture another sample or render one complete run.

```sh
go run ./cmd/replay > sample.html
go run . -log-format=json submit occasionally_fail hello > worker.log
go run ./cmd/replay -input worker.log > replay.html
```

Keep raw logs private. Reports include numeric job and worker IDs, attempt counts, relative times and outcomes. Use one queue per file, at info level, with all attempts finished.

Start the [interactive shell](docs/cli.gif) with `go run . -log-level=error`. Try `submit occasionally_fail hello`, then `jobs`. Jobs stay in memory.

```sh
go vet ./...
go test -race -count=1 ./...
go build ./...
```

[Example handlers](examples/example_jobs.go) · [Register a handler](main.go) · [License](LICENSE)

</details>
