// S3lect <https://s3lect.dev>
// Copyright The Podplane Authors
// SPDX-License-Identifier: Apache-2.0

package s3lect

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
)

var (
	ErrStorageNotFound     = errors.New("object not found")
	ErrStoragePrecondition = errors.New("precondition failed")

	// ErrConditionalWritesUnsupported is returned by CheckStorage when storage
	// doesn't honour PutIfMatch's conditions, so it can't keep two instances
	// from leading at once.
	ErrConditionalWritesUnsupported = errors.New("object storage provider doesn't appear to support the If-Match and If-None-Match preconditions s3lect needs")
)

// Storage provides an abstraction for object storage operations
type Storage interface {
	// Get retrieves an object from storage and returns its contents and its etag
	// Returns ErrStorageNotFound if object does not exist
	Get(ctx context.Context, key string) (data []byte, etag string, err error)

	// PutIfMatch stores an object only if the ETag matches (empty string = must not exist)
	// Returns ErrStoragePrecondition if ETag doesn't match
	PutIfMatch(ctx context.Context, key string, data []byte, etag string) error
}

// CheckStorage checks that s honours PutIfMatch's conditions, using a probe
// object next to the lockfile (lockfilePath + ".check"), never the lockfile
// itself: a write with the wrong ETag and a create of an existing object must
// both fail, and a write with the right ETag must succeed. It returns an
// error wrapping ErrConditionalWritesUnsupported if they don't, and takes 4
// to 6 requests. It's safe to run while electors are running. It can't prove
// the conditions are applied atomically, or that calls honour cancellation.
//
// Electors run it before creating the lockfile, unless
// ElectorConfig.SkipStorageCheck is set. Tools can run it on its own to
// verify storage.
func CheckStorage(ctx context.Context, s Storage, lockfilePath string) error {
	key := lockfilePath + ".check"

	// Make sure the probe exists. Another instance may create it first.
	// Every write gives it new content, so every write changes its ETag.
	_, etag, err := s.Get(ctx, key)
	if errors.Is(err, ErrStorageNotFound) {
		err = s.PutIfMatch(ctx, key, []byte(rand.Text()), "")
		if err != nil && !errors.Is(err, ErrStoragePrecondition) {
			return fmt.Errorf("creating %s: %w", key, err)
		}
		_, etag, err = s.Get(ctx, key)
		if errors.Is(err, ErrStorageNotFound) {
			return fmt.Errorf("%w: it reported a create as successful but didn't store the object", ErrConditionalWritesUnsupported)
		}
	}
	if err != nil {
		return fmt.Errorf("reading %s: %w", key, err)
	}

	// These must fail whatever other instances are doing: nothing deletes the
	// probe, and no object has a random ETag
	switch err := s.PutIfMatch(ctx, key, []byte(rand.Text()), rand.Text()); {
	case err == nil:
		return fmt.Errorf("%w: it accepted a write with the wrong ETag (If-Match ignored)", ErrConditionalWritesUnsupported)
	case !errors.Is(err, ErrStoragePrecondition):
		return fmt.Errorf("writing %s with the wrong ETag: %w", key, err)
	}
	switch err := s.PutIfMatch(ctx, key, []byte(rand.Text()), ""); {
	case err == nil:
		return fmt.Errorf("%w: it accepted a create of an object that already exists (If-None-Match ignored)", ErrConditionalWritesUnsupported)
	case !errors.Is(err, ErrStoragePrecondition):
		return fmt.Errorf("creating %s when it exists: %w", key, err)
	}

	// A write with the right ETag must succeed. If another instance's check
	// changed the probe since we read it, read it again and retry.
	const attempts = 5
	for range attempts {
		switch err := s.PutIfMatch(ctx, key, []byte(rand.Text()), etag); {
		case err == nil:
			return nil
		case !errors.Is(err, ErrStoragePrecondition):
			return fmt.Errorf("writing %s with its ETag: %w", key, err)
		}
		if _, etag, err = s.Get(ctx, key); err != nil {
			return fmt.Errorf("reading %s: %w", key, err)
		}
	}
	return fmt.Errorf("writing %s with the ETag Get returned failed %d times: check the adapter passes ETags through unchanged", key, attempts)
}
