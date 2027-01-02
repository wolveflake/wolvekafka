// Copyright 2023-2026 Wolveflake LLC
// SPDX-License-Identifier: Apache-2.0

package wks

import (
	"fmt"
	"regexp"
	"time"
)

const (
	// minSessionTimeout is the brokers' default group.min.session.timeout.ms.
	minSessionTimeout = 6 * time.Second
	// Kafka allows 249 characters; leave room for the worker suffix.
	maxInstanceIDLength = 240
)

var instanceIDPattern = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// MembershipOptions controls how workers join their consumer groups.
type MembershipOptions struct {
	// InstanceID turns on static membership. It must be unique to this process
	// and the same after a restart, such as a StatefulSet pod name. Each worker
	// joins as "<InstanceID>-<worker number>". Empty means dynamic membership.
	InstanceID string
	// SessionTimeout is how long Kafka waits for a silent member before giving
	// its partitions to others. Zero uses the client default of 45 seconds.
	SessionTimeout time.Duration
}

func (o MembershipOptions) validate() error {
	if o.InstanceID != "" {
		if len(o.InstanceID) > maxInstanceIDLength {
			return fmt.Errorf("group instance id is %d characters; the maximum is %d", len(o.InstanceID), maxInstanceIDLength)
		}
		if !instanceIDPattern.MatchString(o.InstanceID) {
			return fmt.Errorf("group instance id %q may contain only letters, digits, '.', '_', and '-'", o.InstanceID)
		}
	}
	if o.SessionTimeout != 0 && o.SessionTimeout < minSessionTimeout {
		return fmt.Errorf("session timeout %v is below the minimum of %v", o.SessionTimeout, minSessionTimeout)
	}
	return nil
}

// workerInstanceID returns the group.instance.id for one worker. Every worker
// is its own group member, so each needs its own ID.
func (o MembershipOptions) workerInstanceID(worker int) string {
	if o.InstanceID == "" {
		return ""
	}
	return fmt.Sprintf("%s-%d", o.InstanceID, worker)
}
