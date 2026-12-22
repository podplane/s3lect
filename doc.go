// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

// Package s3lect provides leader election over a coordination.Store from
// github.com/podplane/adapters, such as object storage through
// coordination.FromBucket, DynamoDB, or Firestore. Instances claim and renew
// a leader record with conditional writes; see Elector.
//
// Followers can optionally check on the leader through its peer health
// endpoint instead of reading storage. Serve it with NewHealthServer, or add
// NewLeadershipHandler to an existing HTTPS server.
package s3lect
