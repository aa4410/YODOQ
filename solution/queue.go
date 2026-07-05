package solution

import (
	"errors"
	"fmt"
)

// LeasedJob is what a worker receives when it successfully leases a job.
type LeasedJob struct {
	ID             string
	Payload        []byte
	LeaseExpiresAt int64 // milliseconds, in the same frame as Clock.Now()
}

// Clock is the queue's view of time. The test harness supplies a fake clock
// so it can fast-forward past lease expiries without sleeping.
type Clock interface {
	Now() int64 // milliseconds
}

// Stats reports the current size of each job state.
type Stats struct {
	Pending   int // never leased, or failed and waiting
	Leased    int // currently held by a worker (may have expired)
	Completed int // acked successfully
}

// jobState represents the lifecycle state of a job.
type jobState int

const (
	statePending   jobState = iota
	stateLeased
	stateCompleted
)

// job is the internal representation of a queued job.
type job struct {
	id             string
	payload        []byte
	state          jobState
	leasedTo       string // workerID of the current lease holder
	leaseExpiresAt int64  // clock time when the lease expires
}

// JobQueue is what you implement.
//
// LEVELS TO IMPLEMENT:
//  1. Basic Enqueue / Lease / Ack / Fail with no failures
//  2. Worker crash recovery — when a lease expires, the job must be re-leasable
//  3. Bounded duplication under crash + dropped-ack rates of 0.1% to 50%
type JobQueue struct {
	clock        Clock
	nextID       int            // monotonic counter for generating unique IDs
	jobs         map[string]*job // all jobs keyed by ID
	pendingQueue []string        // FIFO queue of job IDs ready to be leased
}

// New constructs an empty queue using the given clock.
func New(clock Clock) *JobQueue {
	return &JobQueue{
		clock:        clock,
		nextID:       0,
		jobs:         make(map[string]*job),
		pendingQueue: make([]string, 0),
	}
}

// Enqueue stores a new job for processing and returns its unique ID.
func (q *JobQueue) Enqueue(payload []byte) (string, error) {
	id := fmt.Sprintf("job-%d", q.nextID)
	q.nextID++

	j := &job{
		id:      id,
		payload: payload,
		state:   statePending,
	}
	q.jobs[id] = j
	q.pendingQueue = append(q.pendingQueue, id)

	return id, nil
}

// reclaimExpiredLeases scans all jobs and moves any with expired leases back
// to the pending queue. This is the "lazy reclamation" strategy — we do it
// at Lease() time rather than via a background goroutine.
func (q *JobQueue) reclaimExpiredLeases() {
	now := q.clock.Now()
	for _, j := range q.jobs {
		if j.state == stateLeased && now >= j.leaseExpiresAt {
			j.state = statePending
			j.leasedTo = ""
			j.leaseExpiresAt = 0
			q.pendingQueue = append(q.pendingQueue, j.id)
		}
	}
}

// Lease atomically reserves the next available job for `workerID` for
// `leaseMS` milliseconds. Returns (nil, nil) when no job is available.
func (q *JobQueue) Lease(workerID string, leaseMS int64) (*LeasedJob, error) {
	// First, reclaim any expired leases so those jobs become available.
	q.reclaimExpiredLeases()

	// Pop the first truly-pending job from the queue.
	for len(q.pendingQueue) > 0 {
		candidateID := q.pendingQueue[0]
		q.pendingQueue = q.pendingQueue[1:]

		j, exists := q.jobs[candidateID]
		if !exists {
			continue
		}
		// Skip jobs that are no longer pending (e.g., already completed or
		// re-leased via a different path).
		if j.state != statePending {
			continue
		}

		// Lease this job.
		now := q.clock.Now()
		j.state = stateLeased
		j.leasedTo = workerID
		j.leaseExpiresAt = now + leaseMS

		return &LeasedJob{
			ID:             j.id,
			Payload:        j.payload,
			LeaseExpiresAt: j.leaseExpiresAt,
		}, nil
	}

	// No pending jobs available.
	return nil, nil
}

// Ack marks a job as completed. Returns an error if `workerID` is not
// the current lease holder (e.g. the lease expired and was reassigned).
func (q *JobQueue) Ack(workerID, jobID string) error {
	j, exists := q.jobs[jobID]
	if !exists {
		return errors.New("job not found")
	}

	if j.state != stateLeased {
		return errors.New("job is not currently leased")
	}

	if j.leasedTo != workerID {
		return errors.New("worker does not hold the lease for this job")
	}

	// Reject stale acks: if the lease has expired, this worker no longer
	// owns the job even if leasedTo still matches (the job may not have been
	// reclaimed yet, but the lease contract has expired).
	now := q.clock.Now()
	if now >= j.leaseExpiresAt {
		return errors.New("lease has expired — stale ack rejected")
	}

	j.state = stateCompleted
	j.leasedTo = ""
	j.leaseExpiresAt = 0

	return nil
}

// Fail releases the lease without completing. The job becomes immediately
// re-leasable.
func (q *JobQueue) Fail(workerID, jobID string) error {
	j, exists := q.jobs[jobID]
	if !exists {
		return errors.New("job not found")
	}

	if j.state != stateLeased {
		return errors.New("job is not currently leased")
	}

	if j.leasedTo != workerID {
		return errors.New("worker does not hold the lease for this job")
	}

	j.state = statePending
	j.leasedTo = ""
	j.leaseExpiresAt = 0
	q.pendingQueue = append(q.pendingQueue, j.id)

	return nil
}

// Stats returns counts of jobs by state. Used for harness progress checks.
func (q *JobQueue) Stats() Stats {
	var s Stats
	for _, j := range q.jobs {
		switch j.state {
		case statePending:
			s.Pending++
		case stateLeased:
			s.Leased++
		case stateCompleted:
			s.Completed++
		}
	}
	return s
}
