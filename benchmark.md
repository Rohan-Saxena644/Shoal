# Shoal benchmarks and experiments

[Project overview](README.md) · [Prefix routing](#prefix-routing) · [Key movement](#key-movement) · [Failure detection](#failure-detection) · [Go benchmarks](#go-benchmarks) · [CPU profile](#cpu-profile)

**Can routing by shared prompt context improve cache reuse, and what happens when a busy worker fails?** In this workload, prefix affinity raised the healthy hit rate by **50.68 percentage points**. The same policy sent **123 more requests** to the unavailable worker before SWIM removed it. Both results depend on the workload and which worker fails.

Run commands from the [Shoal repository](https://github.com/Rohan-Saxena644/Shoal) root with Go 1.27.4. The first three experiments use deterministic inputs. Only the Go benchmarks measure elapsed CPU workload time on the host. No experiment requires a model, GPU, or running UDP cluster.

## Prefix routing

```bash
go test -count=1 -v ./internal/swim -run '^TestInferenceRouting$'
```

[Replay and counters](internal/swim/inference_test.go) · [Routing](internal/inference/router.go) · [Cache](internal/inference/worker.go)

Both policies replay the same 10,000 unique questions with fresh caches and a fresh five-node simulation. The generator uses seed 42. Each request has a 90% chance of drawing uniformly from 64 shared document contexts and a 10% chance of using a one-off context. Each worker can retain 32 exact prefixes and evicts the least recently used entry. The working set exceeds one worker's capacity.

Round-robin cycles through worker IDs. Prefix affinity maps the system context to one worker using 128 virtual nodes per worker. It has no visibility into queue depth or actual cache contents. The simulation counts one hit when the selected worker already has that exact context. It models neither partial token matches nor the cost of computing an answer.

### Timeline and results

One request arrives every 10 ms of virtual time. After 5,000 requests, the simulation stops worker `node-004` and its protocol. Both strategies follow `node-000`'s membership view. At 58 s, eight seconds after the crash, its SWIM callback removes the worker. The experiment uses default probe timeouts and immediate packet delivery between live nodes.

| Window | Attempts per policy | Round-robin hits / served | Prefix hits / served | Failed attempts, round-robin / prefix |
| --- | ---: | ---: | ---: | ---: |
| Five healthy workers | 5,000 | 1,874 / 5,000 (37.48%) | 4,408 / 5,000 (88.16%) | 0 / 0 |
| Crashed, still eligible | 800 | 259 / 640 (40.47%) | 465 / 517 (89.94%) | 160 / 283 |
| First 100 after removal | 100 | 47 / 100 (47%) | 70 / 100 (70%) | 0 / 0 |
| Remaining four workers | 4,100 | 1,606 / 4,100 (39.17%) | 3,698 / 4,100 (90.20%) | 0 / 0 |

**Hit rate = hits / served.** A request sent to a crashed worker fails without reaching a cache. There are no retries. During detection, the failed fraction of all attempts was 20% for round-robin and 35.38% for affinity. Reading hit rate alone would hide that cost.

### Load by worker

| Worker | Healthy round-robin | Healthy affinity | After removal, round-robin | After removal, affinity |
| --- | ---: | ---: | ---: | ---: |
| node-000 | 1,000 | 1,028 | 1,050 | 1,023 |
| node-001 | 1,000 | 1,092 | 1,050 | 1,053 |
| node-002 | 1,000 | 796 | 1,050 | 1,092 |
| node-003 | 1,000 | 433 | 1,050 | 1,032 |
| node-004 | 1,000 | 1,651 | 0 | 0 |

The test always stops the fifth worker. It happened to be the busiest under affinity, with 33.02% of healthy traffic. After removal, surviving workers start cold for newly assigned contexts. The two post-removal windows show a dip and recovery on this trace. They do not establish a universal recovery time.

A useful follow-up is to repeat the experiment with each worker as the victim, different seeds, and caches large enough to hold the shared contexts. The experiment measures routing and simulated cache reuse. It provides no estimate of GPU throughput, token savings, or end-to-end latency.

## Key movement

```bash
go test -count=1 -v ./internal/ring -run '^TestKeyMovement$'
```

[Ring test](internal/ring/ring_test.go) · [Ring implementation](internal/ring/ring.go)

Start with A–D (IDs `a` through `d`), hash the decimal strings `0` through `99999`, add `e`, then remove it. The test checks that insertion order yields the same owners, all changes on join go to E, and removing E restores the original owners. Each row shows the five-member distribution.

| Vnodes per member | A | B | C | D | E | Changed on each join or leave |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 22,398 | 41,548 | 3,323 | 7,813 | 24,918 | 24.918% |
| 32 | 17,419 | 17,638 | 21,593 | 21,494 | 21,856 | 21.856% |
| 128 | 24,519 | 17,769 | 19,917 | 19,446 | 18,349 | 18.349% |
| 512 | 21,345 | 19,655 | 19,791 | 19,604 | 19,605 | 19.605% |

A perfectly even fifth member would own 20%. More positions generally reduce imbalance, but individual assignments depend on the chosen IDs. These counts measure changed lookup results. No values or cached contexts are copied. The CLI separately tracks a smaller sample of 1,000 keys.

## Failure detection

```bash
go test -count=1 -v ./internal/swim -run '^TestCrashTraffic$'
```

[100-node simulation](internal/swim/benchmark_test.go) · [Packet delivery](internal/swim/protocol_test.go)

One member is offline from the start. The other 99 use default settings, independent deterministic seeds, 25 ms virtual ticks and immediate delivery among survivors.

| Observation | Result |
| --- | ---: |
| First survivor declares the victim dead | 9 simulated seconds |
| All 99 survivors agree | 16 simulated seconds |
| Other live members marked unavailable at the final check | 0 |
| Attempted sends until agreement, including sends to the victim | 1,644 |
| JSON payload bytes across those sends, excluding network headers | 272,888 |
| Attempted sends per survivor per simulated second | 1.04 |

This run measures cluster-wide agreement. The five-worker routing experiment above uses one observer's decision. Neither result is a guaranteed detection deadline.

## Go benchmarks

```bash
go test -run '^$' -bench . -benchmem -benchtime=400ms -count=3 -p 1 ./internal/ring ./internal/swim
```

[Ring benchmark](internal/ring/benchmark_test.go) · [Protocol benchmark](internal/swim/benchmark_test.go)

Recorded with Go 1.27.4 on Linux amd64, Intel Core i7-13620H, 16 logical CPUs visible to Go. Each cell is the median of three runs. The per-operation cost is an average within each run, not a tail latency percentile. Hardware and background load affect timings.

| Members | Lookup | Lookups/s | Remove + re-add | Healthy round | Simulated probes/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 128.4 ns | 7.79M | 0.190 ms | 0.024 ms | 416,489 |
| 100 | 154.0 ns | 6.49M | 2.988 ms | 0.638 ms | 156,691 |
| 200 | 162.8 ns | 6.14M | 6.770 ms | 1.282 ms | 155,996 |

- **Lookup** hashes one of 65,536 prebuilt strings and performs a binary search. All sizes used 128 vnodes per member and measured 0 B and 0 heap allocations per lookup.
- **Remove + re-add** measures the combined cost of removing the same member and rebuilding its positions. This excludes sample reporting, cache warming and network traffic.
- **Healthy round** advances the simulation by one probe interval. Every node sends one probe and the test drains the in-memory message queue. Probes/s measures how fast the host executes this simulation. The live nodes schedule probes every two seconds by default.

## CPU profile

```bash
go test ./internal/swim -run '^$' -bench '^BenchmarkHealthyRound$/^100$' -cpuprofile /tmp/shoal.cpu -o /tmp/shoal.test
go tool pprof -top -cum /tmp/shoal.test /tmp/shoal.cpu
```

In the original 100-node profile, sorting eligible peer IDs accounted for about 51% of cumulative CPU samples. Since the configured ID list is static, the protocol now sorts it at initialization and still filters and shuffles on each probe. Adding dynamic discovery would require refreshing that list.

| One profiled 100-node run per version | Before | After |
| --- | ---: | ---: |
| Time per healthy round | 1.342 ms | 0.567 ms |
| Bytes allocated per round | 542,551 | 275,728 |
| Allocations per round | 3,549 | 2,874 |

This was a paired development measurement. The command profiles the current version only. The unprofiled three-run medians above are a separate measurement.
