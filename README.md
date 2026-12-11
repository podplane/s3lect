# S3lect

S3lect is a leader election package for Go which uses S3 / object storage as the coordination mechanism. Any object storage provider which supports conditional writes (e.g. If-Match/If-None-Match) can be used.

It is designed for cloud-native applications that require reliable leader election with minimal operational overhead and cost-effective scaling.

S3lect uses the consistency guarantees and atomic operations of object storage to provide safe leader election across multiple instances, with configurable polling intervals and an optional peer-polling setting for object storage read/cost reduction.

S3lect is a subproject of [Podplane](https://podplane.dev), the Open Source Kubernetes distribution & PaaS. S3lect was created by [Nadrama](https://nadrama.com) for use in [Netsy](https://netsy.dev) and [Nstance](https://nstance.dev).

## Key Features

- **Object-storage-based coordination**: No additional infrastructure required beyond S3/object storage
- **Two polling modes**: Frequent + infrequent storage polling, or peer mode with HTTPS checks to the leader while it's stable
- **Peer communication mode**: Optional HTTP-based leader health checks to minimize storage reads during polling
- **Configurable timeouts**: Tunable leader detection and failover timing
- **Simple retry logic**: Built-in resilience to transient failures such as networking errors

## Leader Election Algorithm

### Core Algorithm

1. **Read leader lockfile** from storage at the configured lockfile key/path

2. **Followers evaluate leader status**:
   - If no lockfile exists → attempt to become leader, using empty ETag
   - If the leader has resigned → attempt to become leader, using last known ETag
   - If the leader hasn't updated within `LeaderTimeout + FrequentInterval` → attempt to become leader, using last known ETag. The extra `FrequentInterval` gives a leader that doesn't know it has timed out, for example because it's cut off from object storage, time to step down first and avoid a "split-brain" scenario
   - If the lockfile is this instance's own, written before it restarted (see `ServerTokenPath`) → take it back straight away

3. **Attempting to become leader**:
   - Write new leader record with conditional object storage operations (using ETag from point 2 above), exit attempt on failure
   - On success, lead straight away: `IsLeader()` returns true and `OnAcquireLeadership` runs

4. **Remaining a leader**: 
   - Leaders continuously update their timestamp in object storage every (configurable) interval
   - If updates keep failing, `IsLeader()` returns false once `LeaderTimeout` has passed since its last successful update, and `OnLoseLeadership` runs at the same time. Other instances wait an extra `FrequentInterval` before taking over, as a margin for clock skew and for `OnLoseLeadership` to finish (see [Clock Synchronization](#clock-synchronization))

5. **Stopping**: `Stop()` steps down straight away (`IsLeader()` returns false), waits for any in-progress check to finish, then resigns so another instance can take over without waiting for the timeout.

### Polling Modes

Followers check on the leader in one of the two modes below. The leader itself always renews its record every `FrequentInterval` (default: 5 seconds), which must be less than `LeaderTimeout`. A leader that resigns marks its record as such, so the next check takes over straight away.

**Frequent + Infrequent (default)**
- Followers always read object storage directly
- Every `FrequentInterval` (default: 5 seconds) during transitions: when there's no leader, the leader looks stale, or a read or claim fails
- Every `InfrequentInterval` (default: 30 seconds) once they've found an active leader
- Fewer storage reads, at the cost of slower failover: a follower can take up to `LeaderTimeout + InfrequentInterval` to take over from a leader that stopped without resigning (about 45 seconds with the defaults)
- Set `InfrequentInterval` equal to `FrequentInterval` for the fastest failover

**Peer Mode (recommended when instances can reach each other)**
- During transitions, followers read object storage every `FrequentInterval`, as above
- Once they've found an active leader, followers check its health via its HTTPS API every `FrequentInterval` instead of reading storage (see [Peer Communication Protocol](#peer-communication-protocol))
- If a peer check fails, followers read storage straight away and go back to transitions
- No storage reads while the leader is healthy, and fast failover (at most `LeaderTimeout + 2 × FrequentInterval`, 25 seconds with the defaults)
- `InfrequentInterval` isn't used
- Every instance must serve the peer health endpoint, either with `NewHealthServer` or by adding `NewLeadershipHandler` to an existing HTTPS server

### Object Storage File Format

The object storage file format is a JSON document with the following fields:

- `leaderID`: Unique identifier for the current leader instance
- `leaderAddr`: Network address of the current leader (for peer communication)
- `leaderToken`: Token identifying the instance that wrote the record, so a record counts as an instance's own only if both `leaderID` and `leaderToken` match
- `lastUpdated`: Timestamp of the last update to the leader record

e.g.

```json
{
  "leaderID": "server-001",
  "leaderAddr": "10.0.1.42:8443",
  "leaderToken": "9f86d081884c7d659a2feaa0c55ad015",
  "lastUpdated": "2024-10-27T10:30:45Z"
}
```

When a leader resigns, it adds a `resignedAt` timestamp so others can take over straight away.

### Peer Communication Protocol

When peer mode is enabled, followers that have found an active leader will, every `FrequentInterval`:

1. **Attempt peer health check**: HTTPS GET to `https://{leaderAddr}{peerHealthPath}` using cached leader address (default peer health path: `/health/leadership`)
2. **On success**: Use the leader data from peer response, skip storage read entirely, continue peer checks  
3. **On failure**: Fall back to storage read to get current leader info, switch to frequent interval with direct storage polling, and return to peer checks once a storage read finds the leader again

The peer health endpoint returns the same JSON fields as the object storage record (as described in the previous section above), with `lastUpdated` set to the time of the response. An instance that isn't leading responds with 404 instead.

* We have opted to use a JSON HTTP API instead of gRPC or alternative for simplicity and parity with the object storage lockfile format

### Resilience and Retry Logic

Peer health checks retry automatically:

1. **Immediate attempt**
2. **100ms delayed retry** on failure
3. **1-second delayed retry** on second failure
4. **Give up** and fall back to reading object storage

Each attempt can take up to `PeerTimeout`, so a leader that hangs instead of refusing connections can delay a check by about 10 seconds with the defaults.

Object storage calls aren't retried within a cycle; a failed call switches to the frequent interval, so the next attempt comes one `FrequentInterval` later.

This provides resilience against transient network issues while maintaining responsive failover timing.

## Configuration

S3lect is configured through the `ElectorConfig` structure:

- **LockfilePath** (required): object storage key/path for the leader lockfile (e.g., "leader/my-group.json")
- **ServerID** (required): Unique identifier for this instance
- **ServerTokenPath**: File holding a token that identifies this instance in the lockfile, created with a random token if missing, along with any missing parent directories. It stops another instance given the same `ServerID` by mistake from taking over its record, and lets this instance reclaim its own record straight away after a restart. Keep it on storage only this instance uses, such as a Kubernetes `emptyDir`; it can also point at a file like `/proc/sys/kernel/random/boot_id`, but if you run multiple instances on the same host they will share a token and a duplicate `ServerID` on that host goes undetected. If unset, each elector uses a random token, and a restarted instance waits for its old record to time out
- **ServerAddr** (required in peer mode): Network address for peer communication (e.g., "10.0.1.42:8443"). `EnablePeerMode()` returns an error if it isn't set
- **FrequentInterval**: Leader renewal interval, and follower polling interval during transitions (default: 5s). Must be less than LeaderTimeout
- **InfrequentInterval**: Follower storage polling interval once a leader is established, when peer mode is off (default: 30s). Must be at least FrequentInterval
- **LeaderTimeout**: Time before considering leader failed (default: 15s)
- **PeerMode**: Enable HTTP-based leader health checks (default: false)
- **PeerHealthPath**: HTTP path for the peer leader health check endpoint (default: "/health/leadership")
- **PeerTimeout**: Timeout for peer health check requests (default: 3s)
- **PeerCACert**: CA certificate for validating peers' HTTPS certificates
- **OnAcquireLeadership** / **OnLoseLeadership**: Leadership callbacks (see below)

`UpdateConfig()` applies new settings to a running elector, and new intervals take effect straight away. `LockfilePath` and `ServerID` can't change while the elector is running.

## Integration Requirements

### Storage Interface

S3lect requires a storage implementation providing:
- `Get(ctx, key)` - Read object and return it with its ETag
- `PutIfMatch(ctx, key, data, etag)` - Conditional put operation (using ETag from `Get`). An empty ETag means the object must not exist yet (If-None-Match: *)

Pass the storage implementation as `Storage` in `S3ElectorOptions` (required).

### Leadership Callbacks

- **OnAcquireLeadership** runs after becoming leader. If it returns an error, the instance resigns.
- **OnLoseLeadership** runs after losing leadership, always after `OnAcquireLeadership` has returned.

Callbacks should return promptly when their `ctx` is cancelled. Don't call `Stop()` from a callback, as it will hang; use `go elector.Stop()` instead.

### Clock Synchronization

S3lect relies on instances' clocks agreeing. The leader writes `lastUpdated` using its own wall clock, and other instances compare it with their own wall clocks to decide whether the leader has timed out. The leader measures its own lease on its monotonic clock, so a wall clock step on the leader itself doesn't change when it stops leading.

What matters is skew: how far a follower's clock runs ahead of the leader's. When the leader's lease runs out, `LeaderTimeout` after its last update, it stops counting as leader (`IsLeader()` returns false) and runs `OnLoseLeadership` straight away. A follower only takes over once its clock reads `lastUpdated + LeaderTimeout + FrequentInterval`. If its clock is ahead, it takes over that much sooner. So the old and new leaders never overlap while:

- **Skew is below `FrequentInterval`** (5 seconds by default), for work gated on `IsLeader()`.
- **Skew plus the time `OnLoseLeadership` takes to stop leader-only work is below `FrequentInterval`**, for work started and stopped by the hooks.

With more skew than that, both instances can run leader-only work for the difference. Conditional writes still mean only one instance ever holds the lockfile. A follower's clock running behind the leader's only delays failover.

#### Expected skew

Plan for a worst case of **2 seconds** between instances running clock synchronization:

- **In normal operation**, chrony or NTP keeps clocks within about a millisecond of a cloud provider's time service, and within a few milliseconds of public NTP servers (see [chrony accuracy examples](https://chrony-project.org/examples.html)).
- **Mixing leap-smearing time sources** (AWS, Google) with stepping ones (most public NTP servers) puts instances up to about 0.5 seconds apart around a leap second (see [leap smear](https://developers.google.com/time/smear)). Use one kind of source for all instances. A leap second stepped into every clock is otherwise harmless: it only delays failover by up to 1 second.
- **At boot**, an instance's clock is only stepped into sync after chrony's first few updates, by default when it's more than 1 second off. Start the application after the clock is synchronized, for example by ordering it after `time-sync.target` with `chrony-wait.service` enabled.

Larger offsets come from misconfiguration (no time sync, or ntpd running with `-x`) or from a VM being paused or migrated, which can leave its clock seconds behind until it resyncs (see [avoiding clock drift on VMs](https://www.redhat.com/en/blog/avoiding-clock-drift-vms)). Alert when an instance loses sync or its offset passes a few hundred milliseconds.

The defaults leave 5 seconds of margin, 2.5 times the expected worst case. If you lower `FrequentInterval`, keep it well above 2 seconds plus your `OnLoseLeadership` time.

#### Netsy

Netsy uses the defaults (`FrequentInterval` 5 seconds, `LeaderTimeout` 15 seconds) and starts and stops its Elector work in the hooks. Its `OnLoseLeadership` cancels that work and returns straight away, so Netsy tolerates just under 5 seconds of skew, minus the time its Elector loops take to notice the cancellation.

## Operational Characteristics

- **Failover time**: after a leader crashes, with the defaults, 20-25 seconds in peer mode (`LeaderTimeout + FrequentInterval`, plus up to one `FrequentInterval` to notice) and 20-45 seconds without it (up to `LeaderTimeout + InfrequentInterval`); after a leader resigns, at a follower's next check (`FrequentInterval` in peer mode, `InfrequentInterval` without it)
- **Scalability**: Follower count doesn't significantly impact leader object storage operations in peer mode
- **Dependencies**: Only requires object storage, standard HTTP client, and synchronized clocks (see [Clock Synchronization](#clock-synchronization))

## License

S3lect is licensed under the Apache License, Version 2.0.
Copyright The Podplane Authors.
See the [LICENSE](./LICENSE) file for details.
