# S3lect

S3lect is a leader election package for Go which can use S3/object storage that supports conditional writes (If-Match/If-None-Match), DynamoDB, or Firestore for coordination.

It is designed for cloud-native applications that require reliable leader election with minimal operational overhead and cost-effective scaling.

The supported providers are implemented through a `coordination.Store` from [Podplane adapters](https://github.com/podplane/adapters).

S3lect uses the store's consistency guarantees and atomic conditional writes to provide safe leader election across multiple instances, with configurable polling intervals and an optional peer-polling setting for storage read/cost reduction.

S3lect is a subproject of [Podplane](https://podplane.dev), the Open Source Kubernetes distribution & PaaS. S3lect was created by [Nadrama](https://nadrama.com) for use in [Netsy](https://netsy.dev) and [Nstance](https://nstance.dev).

## Key Features

- **Storage-based coordination**: No additional infrastructure required beyond the selected storage provider
- **Two polling modes**: Frequent + infrequent storage polling, or peer mode with HTTPS checks to the leader while it's stable
- **Peer communication mode**: Optional HTTP-based leader health checks to minimize storage reads during polling
- **Configurable timeouts**: Tunable leader detection and failover timing
- **Simple retry logic**: Built-in resilience to transient failures such as networking errors

## Guarantees and Assumptions

Only one instance can ever win the leader record/lockfile for a given term. Every claim is a conditional write, so if two instances race, one succeeds and the other fails, whatever their clocks say.

Leader-only work (from the start of `OnAcquireLeadership` to the end of `OnLoseLeadership`) won't overlap between instances as long as:

- clocks are within 2 seconds of each other (see [Clock Synchronization](#clock-synchronization))
- every instance uses the same `FrequentInterval`, `LeaderTimeout` and `LeaderShutdownGrace` settings
- `OnAcquireLeadership` finishes well within `LeaderTimeout - FrequentInterval` (10 seconds by default)
- `OnLoseLeadership` finishes within `LeaderShutdownGrace`
- your store applies `Put`'s conditions atomically, and returns promptly when `ctx` is cancelled (run `coordination.Check` to confirm it applies them at all; see [Store](#store))

A process can still pause after checking `IsLeader()` and write once another instance has taken over. If that would cause damage, include the leadership term in your writes and reject older ones, which works even if clocks drift (see [Fencing Leader-Only Work](#fencing-leader-only-work)).

`TestSimulatedElection` exercises all of this with several instances, slow and failing storage, clock skew, and random stops and resignations.

## Leader Election Algorithm

### Core Algorithm

1. **Read the leader record** from the store at `LockfileKey`

2. **Followers evaluate leader status**:
   - If no record exists → attempt to become leader, requiring that the record still doesn't exist
   - If the leader has resigned → respect any successor preference, then try to claim the record at the version just read
   - If the leader hasn't updated within `LeaderTimeout + LeaderShutdownGrace + FrequentInterval` → attempt to become leader, at the version just read. A leader that can't renew stops leading at `LeaderTimeout`, even if it's cut off from the store. `LeaderShutdownGrace` gives it time to shut down its leader-only work, and `FrequentInterval` absorbs clock skew, avoiding a "split-brain" scenario
   - If the record is this instance's own, written before it restarted (see `ServerTokenPath`) → take it back straight away

3. **Attempting to become leader**:
   - Write a new leader record with a conditional write (using the version from point 2 above), exit attempt on failure
   - If the claim is confirmed before its write deadline, `IsLeader()` returns true and `OnAcquireLeadership` runs. A late acknowledgement never starts leader-only work

4. **Remaining a leader**: 
   - Leaders update their timestamp in the store every (configurable) interval, conditional on the version their last write returned, so they don't read the record first
   - If a renewal's condition fails, including S3's 409 `ConditionalRequestConflict`, the leader steps down straight away unless a retry confirms its own earlier write (see [Resilience and Retry Logic](#resilience-and-retry-logic))
   - If updates keep failing, the leader stops leading once `LeaderTimeout` has passed since its last successful update: `IsLeader()` returns false and `OnLoseLeadership` runs, with `LeaderShutdownGrace` to shut down leader-only work before anyone can take over (see [Clock Synchronization](#clock-synchronization))

5. **Stopping**: `Stop()` steps down straight away (`IsLeader()` returns false), waits for any in-progress check to finish, runs `OnLoseLeadership` to completion, then resigns so another instance can take over without waiting for the timeout. Cancelling the context passed to `Start()` shuts down the same way, stepping down once any in-progress check has returned. `Start()` returns an error until shutdown has finished.

6. **Resigning**: `Resign()` gives up leadership but keeps the instance in the election, for example when it can't do the leader's work. It steps down straight away, runs `OnLoseLeadership`, and marks the record resigned so another instance takes over at its next check. The instance won't claim leadership again until every follower has had a chance to: at least `LeaderTimeout`, and one follower check interval (`FrequentInterval` in peer mode, `InfrequentInterval` otherwise) plus `FrequentInterval`. That's 15 seconds with the defaults in peer mode, and 35 seconds without it.

To give one server a head start, call `(*Elector).ResignTo(serverID)`. Like `Resign()`, it returns before cleanup finishes. After cleanup and a successful resignation write, `OnResigned(successor)` can notify that server to call `Wake()`. This skips the poll delay and the HTTP check of the old leader. Return promptly from the callback and don't call `Stop()` directly.

The preferred successor can claim the lock immediately. Other servers wait until `resignedAt + FrequentInterval + HandoverGrace` (7 seconds by default). If they see the resignation before then, they schedule a check at the deadline. Clock skew and write latency can shorten the head start. An empty server ID skips the preference and callback.

### Polling Modes

Followers check on the leader in one of the two modes below. The leader renews its record every `FrequentInterval` (default: 5 seconds), which must be less than `LeaderTimeout`.

In both modes, if a follower finds an expired lease but it's too early to take over, it checks storage again at the takeover deadline or its next regular poll, whichever comes first.

**Frequent + Infrequent (default)**
- Followers always read the store directly
- Every `FrequentInterval` (default: 5 seconds) during transitions: when there's no leader, the leader looks stale, or a read or claim fails
- Every `InfrequentInterval` (default: 30 seconds) once they've found an active leader
- Fewer storage reads, at the cost of slower failover: a follower can take up to `LeaderTimeout + InfrequentInterval` to take over from a leader that stopped without resigning (about 45 seconds with the defaults)
- Set `InfrequentInterval` equal to `FrequentInterval` for the fastest failover

**Peer Mode (recommended when instances can reach each other)**
- During transitions, followers read the store every `FrequentInterval`, as above
- Once they've found an active leader, followers check its health via its HTTPS API every `FrequentInterval` instead of reading storage (see [Peer Communication Protocol](#peer-communication-protocol))
- If a peer check fails, followers read storage straight away and go back to transitions
- No storage reads while the leader is healthy. After a crash, followers can normally take over 23 seconds after the last renewal with the defaults.
- `InfrequentInterval` isn't used
- Every instance must serve the peer health endpoint, either with `NewHealthServer` or by adding `NewLeadershipHandler` to an existing HTTPS server

### Leader Record Format

The leader record's value is a JSON document with the following fields:

- `leaderID`: Unique identifier for the current leader instance
- `leaderAddr`: Network address of the current leader (for peer communication)
- `leaderToken`: Token identifying the instance that wrote the record, so a record counts as an instance's own only if both `leaderID` and `leaderToken` match
- `term`: Leadership term, which goes up by one each time an instance claims the record and stays the same while it renews it (see [Fencing Leader-Only Work](#fencing-leader-only-work))
- `lastUpdated`: Timestamp of the last update to the leader record
- `resignedAt`, `successor`: Resignation timestamp and optional preferred server ID, cleared on the next claim

e.g.

```json
{
  "leaderID": "server-001",
  "leaderAddr": "10.0.1.42:8443",
  "leaderToken": "9f86d081884c7d659a2feaa0c55ad015",
  "term": 42,
  "lastUpdated": "2024-10-27T10:30:45Z"
}
```

When a leader resigns, `resignedAt` marks the start of any successor preference window.

### Peer Communication Protocol

When peer mode is enabled, followers that have found an active leader will, every `FrequentInterval`:

1. **Attempt peer health check**: HTTPS GET to `https://{leaderAddr}{peerHealthPath}` using cached leader address (default peer health path: `/health/leadership`)
2. **On success**: If the response's `leaderToken` matches the one in the last storage read, use the leader data from peer response, skip storage read entirely, continue peer checks. A different token means another instance now has that address, so treat it as a failure
3. **On failure**: Fall back to storage read to get current leader info, switch to frequent interval with direct storage polling, and return to peer checks once a storage read finds the leader again

The peer health endpoint returns the same JSON fields as the leader record (as described in the previous section above), with `lastUpdated` set to the time of the response. An instance that isn't leading responds with 404 instead.

* We have opted to use a JSON HTTP API instead of gRPC or alternative for simplicity and parity with the leader record format

### Resilience and Retry Logic

Peer health checks retry automatically:

1. **Immediate attempt**
2. **100ms delayed retry** on failure
3. **1-second delayed retry** on second failure
4. **Give up** and fall back to reading the store

Each attempt can take up to `PeerTimeout`, so a leader that hangs instead of refusing connections can delay a check by about 10 seconds with the defaults.

Each store request gets up to `StoreTimeout` (2 seconds by default). After a transient failure, s3lect retries a read or write once immediately if time remains. A read and its retry share one `FrequentInterval`. A write gets its own `FrequentInterval` for both attempts and any confirmation read. Renewals also stop at the current lease expiry. During resignation, the read and write share one `FrequentInterval` after cleanup.

The write retry uses the original bytes and condition. If only the retry fails its condition, the first write may have committed despite the error. S3lect reads the record once and accepts it only if the bytes match exactly. The lease still starts at the first write attempt. A condition failure on the first attempt never triggers a retry or confirmation read.

## Configuration

S3lect is configured through the `Config` structure:

- **LockfileKey** (required): Key of the leader record in the store (e.g., "leader/my-group.json"). It must pass `coordination.ValidateKey`: at most 512 bytes, with each `/`-separated segment at most 84 bytes
- **ServerID** (required): Unique identifier for this instance
- **ServerTokenPath**: File holding a token that identifies this instance in the leader record, created with a random token if missing, along with any missing parent directories. It stops another instance given the same `ServerID` by mistake from taking over its record, and lets this instance reclaim its own record straight away after a restart. Keep it on storage only this instance uses, such as a Kubernetes `emptyDir`; it can also point at a file like `/proc/sys/kernel/random/boot_id`, but if you run multiple instances on the same host they will share a token and a duplicate `ServerID` on that host goes undetected. If unset, each elector uses a random token, and a restarted instance waits for its old record to time out
- **ServerAddr** (required in peer mode): Network address for peer communication (e.g., "10.0.1.42:8443"). `EnablePeerMode()` returns an error if it isn't set
- **FrequentInterval**: Leader renewal interval, and follower polling interval during transitions (default: 5s). Must be less than LeaderTimeout
- **StoreTimeout**: Maximum time per store request (default: 2s). Must be less than `FrequentInterval` to leave time for a retry. If `FrequentInterval` is 2s or less, set a shorter `StoreTimeout` explicitly
- **InfrequentInterval**: Follower storage polling interval once a leader is established, when peer mode is off (default: 30s). Must be at least FrequentInterval
- **LeaderTimeout**: How long a leader can go without renewing its record before it stops leading (default: 15s). Others take over `LeaderShutdownGrace + FrequentInterval` after that
- **LeaderShutdownGrace**: Time a leader gets after `LeaderTimeout` to shut down leader-only work before another instance can take over; set it above your slowest shutdown (default: `LeaderTimeout / 5`, 3s). `Stop()` gives it at least this long too, and never cuts the shutdown short
- **HandoverGrace**: Extra time for the preferred successor to claim the lock (default: 2s). Each contender uses its own setting, so set it consistently. Increase it for slow notifications or claims, at the cost of slower fallback if the successor is unavailable. It doesn't affect ordinary resignation or crash recovery.
- **PeerMode**: Enable HTTP-based leader health checks (default: false)
- **PeerHealthPath**: HTTP path for the peer leader health check endpoint (default: "/health/leadership")
- **PeerTimeout**: Timeout for peer health check requests (default: 3s)
- **PeerCACert**: CA certificate for validating peers' HTTPS certificates
- **OnAcquireLeadership** / **OnLoseLeadership**: Leadership callbacks (see below)

Leave a field zero to use its default. `Config()` returns the configuration in use, with the defaults filled in. `UpdateConfig()` applies new settings to a running elector, and new intervals take effect straight away. `LockfileKey` and `ServerID` can't change while the elector is running. It replaces the hooks too, but losing the current leadership still runs the `OnLoseLeadership` hook the instance became leader with.

**Every instance in an election must use the same `FrequentInterval`, `LeaderTimeout` and `LeaderShutdownGrace`.** Followers time the leader with their own settings, so a mismatch, even partway through a rolling change, can let two instances lead at once.

## Integration Requirements

### Store

Pass a `coordination.Store` as `Store` in `Options` (required). The adapters module provides one over object storage, `coordination.FromBucket`, and ones over DynamoDB (`coordination/awsdynamodb`) and Firestore (`coordination/googlefirestore`). Wrap a shared bucket with `storage.WithPrefix` first to keep the record apart from other objects.

```go
store := coordination.FromBucket(bucket)
if err := coordination.Check(ctx, store, "leader/my-group.json.check"); err != nil {
    return err // the store doesn't enforce conditional writes
}
elector, err := s3lect.New(s3lect.Options{
    Store:  store,
    Config: &s3lect.Config{LockfileKey: "leader/my-group.json", ServerID: id},
})
```

The store's calls must return promptly once `ctx` is cancelled or past its deadline, as s3lect relies on this to step down and fail over on time.

Some S3-compatible stores ignore `If-Match` or `If-None-Match`, which would let two instances lead at once. s3lect doesn't check for this itself. Run `coordination.Check` once at startup, against a probe key next to `LockfileKey`, and don't start the elector if it fails. It returns an error wrapping `coordination.ErrConditionalWritesUnsupported` if the store ignores either condition, but can't prove the conditions are atomic.

### Leadership Callbacks

- **OnAcquireLeadership** runs after becoming leader. Returning an error is the same as calling `Resign()`, including running `OnLoseLeadership`, so don't clean up separately. The claim can consume up to `FrequentInterval` of the lease, and the record isn't renewed while the hook runs. Return well within `LeaderTimeout - FrequentInterval` (10 seconds by default). Its `ctx` lasts until `Stop()`, so it can be the parent of leader-only work.
- **OnLoseLeadership** runs after losing leadership, always after `OnAcquireLeadership` has returned. It should shut down leader-only work. Its `ctx` is never cancelled, so the shutdown, such as flushing writes, can finish, even during `Stop()`. When renewals fail, it has `LeaderShutdownGrace` before another instance can take over. `s3lect.LeaderShutdownDeadline(ctx)` returns that time, so the hook can decide what to do with work that won't finish by then, such as abandoning a flush. The same applies during `Stop()`: the record isn't renewed while the hook runs, so another instance may take over after that deadline. s3lect never stops a hook that overruns, so a shutdown that may outlast it needs its own fencing (see [Fencing Leader-Only Work](#fencing-leader-only-work)).

`OnAcquireLeadership` should return promptly when its `ctx` is cancelled, as `Stop()` waits for it. Callbacks can call `Resign()`, but not `Stop()`, which would hang; use `go elector.Stop()` instead.

### Fencing Leader-Only Work

A leader can check `IsLeader()`, then pause, for example in a long garbage collection or while its VM is migrated, and write after another instance has taken over. No check inside s3lect can rule this out, so if a stale write would do damage, the resource being written to must reject it.

`s3lect.LeaderTerm(ctx)` returns the term this instance leads in, from the context of `OnAcquireLeadership` or `OnLoseLeadership`. Every claim of the record gets a higher term than the last, and conditional writes ensure only one instance ever holds each term. Pass the term with each leader-only write, and have the resource reject writes with a lower term than the highest it has seen, for example with `UPDATE ... WHERE fence_term <= $term`, or a conditional write that checks the term stored alongside the data.

```go
OnAcquireLeadership: func(ctx context.Context) error {
    term, _ := s3lect.LeaderTerm(ctx)
    go runLeaderWork(ctx, term) // send term with every write
    return nil
},
```

`elector.HoldsTerm(term)` checks the acquired term and live local lease together. It stops returning true immediately on resignation or expiry, even if a late renewal succeeds. This local check doesn't replace fencing at the resource.

Terms live in the leader record, so deleting it starts the count again from 1. Never delete the record of a running election.

### Clock Synchronization

S3lect relies on instances' clocks agreeing. The leader stamps its record with `lastUpdated` from its own clock, and followers check that time against their own clocks. The leader times its own lease with a monotonic clock, so if its system clock jumps, it still stops leading on time.

When a leader can't renew its record, it stops leading and runs `OnLoseLeadership` at `lastUpdated + LeaderTimeout`. Followers wait until `lastUpdated + LeaderTimeout + LeaderShutdownGrace + FrequentInterval` before taking over. That gap gives the old leader `LeaderShutdownGrace` to shut down its leader-only work, plus `FrequentInterval` to absorb clock skew.

If a follower's clock is ahead of the leader's, it takes over early by that amount. Once skew and shutdown time together exceed the gap (8 seconds with the defaults), the old and new leaders can overlap. A follower whose clock is behind just takes over a little later.

Clock skew can't break the leader record itself. Clocks only decide when a follower tries to take over; conditional writes decide whether it succeeds, so only one instance ever holds the record, and an old leader's next renewal fails once someone else has written it. What skew can cause is overlapping leader-only work. If that work must never overlap, however far clocks drift, fence it (see [Fencing Leader-Only Work](#fencing-leader-only-work)), so a leader that's been replaced can't overwrite the new one's data.

S3lect assumes that, with clock synchronization running, instances' clocks are at worst **2 seconds** apart. Chrony or NTP normally keeps them within milliseconds (see [chrony accuracy examples](https://chrony-project.org/examples.html)), with a few known exceptions:

- **Mixing time sources:** some providers (AWS, Google) spread a leap second over a day, while most public NTP servers jump by a second. Mixing the two can put instances up to half a second apart (see [leap smear](https://developers.google.com/time/smear)), so use the same kind everywhere. When every clock jumps together, a leap second only delays failover by up to a second.
- **At boot:** chrony may take a few updates to correct a clock that's more than a second off. Start the application after the clock has synced, for example after `time-sync.target` with `chrony-wait.service` enabled.
- **Misconfiguration, or a VM that's paused or migrated:** these can leave a clock seconds off (see [avoiding clock drift on VMs](https://www.redhat.com/en/blog/avoiding-clock-drift-vms)). Alert when an instance loses sync or drifts more than a few hundred milliseconds.

The default `FrequentInterval` of 5 seconds is 2.5 times that worst case. If you lower it, keep it well above 2 seconds. For example, Netsy uses the defaults and its `OnLoseLeadership` returns straight away, so it can tolerate just under 8 seconds of skew.

## Operational Characteristics

- **Crash failover**: With the defaults and prompt responses, expect about 23 seconds from the last renewal in peer mode (`LeaderTimeout + LeaderShutdownGrace + FrequentInterval`) and 23–45 seconds without it. A stalled peer check can add up to `3 × PeerTimeout + 1.1s`. Each storage read or write, including retries, can take up to `FrequentInterval`.
- **Resignation**: A follower can take over at its next check unless another server still has [first preference](#core-algorithm).
- **Scalability**: Follower count doesn't significantly impact the leader's store operations in peer mode
- **Dependencies**: Only requires a coordination store, standard HTTP client, and synchronized clocks (see [Clock Synchronization](#clock-synchronization))

## Development

You need Go and [mise](https://mise.jdx.dev). Run `make setup` once to install the other pinned tools, including the GitHub CLI, and the git hooks. Run `gh auth login` if you haven't before, as `gh actions-lock` needs it. Then:

- `make test` runs the tests with the race detector
- `make lint` runs golangci-lint, shellcheck on the shell scripts, and lints the GitHub Actions workflows with actionlint and zizmor
- `make precommit` runs the fast, read-only checks that the pre-commit hook runs before each commit

Run `make help` to list every target. Commits need a DCO sign-off (`git commit -s`), which the commit-msg hook checks.

## Releases

S3lect is a Go module, `github.com/podplane/s3lect/v3`, so a release is a semantic version tag on `main`, such as `v3.0.0`, which Go fetches from the module proxy. There are no binaries or release artifacts. To release, run `make tag VERSION=v3.0.0` on a commit whose CI has passed, then push the tag.

When upgrading from v2, change the import path to `github.com/podplane/s3lect/v3`. If you implement `coordination.Store`, change the last parameter of `Put` from `opts coordination.PutOptions` to `opts ...coordination.PutOption`.

## License

S3lect is licensed under the Apache License, Version 2.0.
Copyright The Podplane Authors.
See the [LICENSE](./LICENSE) file for details.
