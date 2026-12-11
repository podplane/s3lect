// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

// Package s3lect provides leader election using object storage, such as S3,
// as the coordination mechanism. Instances claim and renew a lockfile with
// conditional writes; see S3Elector.
//
// Followers can optionally check on the leader through its peer health
// endpoint instead of reading storage. Serve it with NewHealthServer, or add
// NewLeadershipHandler to an existing HTTPS server.
package s3lect
