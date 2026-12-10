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
   - If the leader has resigned, or hasn't updated within `LeaderTimeout` → attempt to become leader, using last known ETag

3. **Attempting to become leader**:
   - Write new leader record with conditional object storage operations (using ETag from point 2 above), exit attempt on failure
   - Wait one `FrequentInterval` before leading (`IsLeader()` returning true and `OnAcquireLeadership` running), renewing the record at the end of the wait. The old leader may not know it has lost the lockfile yet, for example if it's cut off from object storage, and this gives it time to step down and avoid a "split-brain" scenario
   - Lead straight away, without the wait, when no other leader can still be running: there was no lockfile, the old leader resigned, or the lockfile hasn't been updated for over 5 minutes past `LeaderTimeout + FrequentInterval`

4. **Remaining a leader**: 
   - Leaders continuously update their timestamp in object storage every (configurable) interval
   - If updates keep failing, `IsLeader()` returns false once `LeaderTimeout` has passed since its last successful update, which is when other instances may take over. `OnLoseLeadership` runs at its next check, up to one `FrequentInterval` later, which is why a new leader waits that long before leading

5. **Stopping**: `Stop()` steps down straight away (`IsLeader()` returns false), waits for any in-progress check to finish, then resigns so another instance can take over without waiting for the timeout.

### Polling Modes

Followers check on the leader in one of the two modes below. The leader itself always renews its record every `FrequentInterval` (default: 5 seconds), which must be less than `LeaderTimeout`. A leader that resigns marks its record as such, so the next check takes over and leads straight away. Taking over from a leader that stopped without resigning adds the one `FrequentInterval` wait described above.

**Frequent + Infrequent (default)**
- Followers always read object storage directly
- Every `FrequentInterval` (default: 5 seconds) during transitions: when there's no leader, the leader looks stale, or a read or claim fails
- Every `InfrequentInterval` (default: 30 seconds) once they've found an active leader
- Fewer storage reads, at the cost of slower failover: a follower can take up to `LeaderTimeout + InfrequentInterval` to notice a leader that stopped without resigning, then waits one `FrequentInterval` before leading (about 50 seconds in all with the defaults)
- Set `InfrequentInterval` equal to `FrequentInterval` for the fastest failover

**Peer Mode (recommended when instances can reach each other)**
- During transitions, followers read object storage every `FrequentInterval`, as above
- Once they've found an active leader, followers check its health via its HTTPS API every `FrequentInterval` instead of reading storage (see [Peer Communication Protocol](#peer-communication-protocol))
- If a peer check fails, followers read storage straight away and go back to transitions
- No storage reads while the leader is healthy, and fast failover (about `LeaderTimeout + 2 × FrequentInterval`, 25 seconds with the defaults, including the wait before leading)
- `InfrequentInterval` isn't used
- Every instance must serve the peer health endpoint, either with `NewHealthServer` or by adding `NewLeadershipHandler` to an existing HTTPS server

### Object Storage File Format

The object storage file format is a JSON document with the following fields:

- `leaderID`: Unique identifier for the current leader instance
- `leaderAddr`: Network address of the current leader (for peer communication)
- `lastUpdated`: Timestamp of the last update to the leader record

e.g.

```json
{
  "leaderID": "server-001",
  "leaderAddr": "10.0.1.42:8443",
  "lastUpdated": "2024-10-27T10:30:45Z"
}
```

When a leader resigns, it adds a `resignedAt` timestamp so others can take over straight away.

### Peer Communication Protocol

When peer mode is enabled, followers that have found an active leader will, every `FrequentInterval`:

1. **Attempt peer health check**: HTTPS GET to `https://{leaderAddr}{peerHealthPath}` using cached leader address (default peer health path: `/health/leadership`)
2. **On success**: Use the leader data from peer response, skip storage read entirely, continue peer checks  
3. **On failure**: Fall back to storage read to get current leader info, switch to frequent interval with direct storage polling, and return to peer checks once a storage read finds the leader again

The peer health endpoint returns the same JSON fields as the object storage record (as described in the previous section above), with `lastUpdated` set to the time of the response. An instance that isn't leading, including one still waiting to lead after taking over, responds with 404 instead.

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

- **OnAcquireLeadership** runs after becoming leader, which comes one `FrequentInterval` after claiming the lockfile when taking over from a leader that may still be running (see [Core Algorithm](#core-algorithm)). If it returns an error, the instance resigns.
- **OnLoseLeadership** runs after losing leadership, always after `OnAcquireLeadership` has returned.

Callbacks should return promptly when their `ctx` is cancelled. Don't call `Stop()` from a callback, as it will hang; use `go elector.Stop()` instead.

### Clock Synchronization

S3lect relies on instances' clocks agreeing. The leader writes `lastUpdated` using its own clock, and other instances compare it with their own clocks to decide whether the leader has timed out. The leader stops counting itself as leader `LeaderTimeout` after its last successful update, measured on its own clock.

If an instance's clock runs ahead of the leader's by some amount, it treats the leader as timed out that much early. The one `FrequentInterval` wait before leading absorbs some of this, but with more skew than that the new leader can start while the old leader still counts itself as leader. Conditional writes mean only one instance ever holds the lockfile, but both may run leader-only work for that long. If an instance's clock runs behind, failover is delayed by the same amount.

Skipping the wait for a lockfile that hasn't been updated for over 5 minutes past its timeout also relies on clocks, with 5 minutes of margin.

Run clock synchronization (such as NTP or chrony, or your cloud provider's time service) on every instance, and keep clock skew well below `LeaderTimeout`.

## Operational Characteristics

- **Failover time**: after a leader crashes, with the defaults, 20-25 seconds in peer mode (`LeaderTimeout` plus up to one `FrequentInterval` to notice, plus one `FrequentInterval` wait) and 20-50 seconds without it (up to one `InfrequentInterval` to notice instead); after a leader resigns, at a follower's next check (`FrequentInterval` in peer mode, `InfrequentInterval` without it)
- **Scalability**: Follower count doesn't significantly impact leader object storage operations in peer mode
- **Dependencies**: Only requires object storage, standard HTTP client, and synchronized clocks (see [Clock Synchronization](#clock-synchronization))

## License

S3lect is licensed under the Apache License, Version 2.0.
Copyright The Podplane Authors.
See the [LICENSE](./LICENSE) file for details.
