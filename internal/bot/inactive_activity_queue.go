package bot

import (
	"context"
	"sync"
)

// inactiveActivityQueue is a zero-value-ready FIFO for one Bot and fence. The
// fence credits bound both queued and running work. An entry in channels, even
// with an empty slice, means a drain owns that channel.
type inactiveActivityQueue struct {
	mu       sync.Mutex
	channels map[string][]inactiveActivityQueueJob
}

type inactiveActivityQueueJob struct {
	credit  *inactiveActivityCredit
	run     func(context.Context)
	abandon func()
	settled func()
}

// enqueue takes exclusive ownership of an unsettled credit admitted by fence
// for channelID. True means queued, not necessarily run. For a valid credit,
// false means shutdown refused the job and enqueue already abandoned and settled
// it. A nil credit is rejected without callbacks. run must be non-nil; abandon
// and settled are optional.
//
// run receives the Bot lifecycle context. After shutdown, the drain abandons
// unstarted jobs as soon as its current callback returns. abandon also handles
// refusal or a recovered run panic. settled runs after the credit is returned
// and should only signal a coalesced wake. Call without locks the callbacks may
// acquire: abandon and settled may run before enqueue returns.
func (q *inactiveActivityQueue) enqueue(b *Bot, fence *inactiveActivityFence, channelID string, credit *inactiveActivityCredit, run func(context.Context), abandon func(), settled func()) bool {
	if credit == nil {
		return false
	}
	job := inactiveActivityQueueJob{credit: credit, run: run, abandon: abandon, settled: settled}
	ctx := b.backgroundContext()
	q.mu.Lock()
	if ctx.Err() == nil {
		jobs, draining := q.channels[channelID]
		// The new drain cannot inspect the queue until its first job is installed.
		if draining || b.goBackground("inactive_activity_queue", func() { q.drain(ctx, fence, channelID) }) {
			if q.channels == nil {
				q.channels = make(map[string][]inactiveActivityQueueJob)
			}
			q.channels[channelID] = append(jobs, job)
			q.mu.Unlock()
			return true
		}
	}
	q.mu.Unlock()
	job.finish(fence, false)
	return false
}

func (q *inactiveActivityQueue) drain(ctx context.Context, fence *inactiveActivityFence, channelID string) {
	for {
		q.mu.Lock()
		jobs := q.channels[channelID]
		if len(jobs) == 0 {
			delete(q.channels, channelID)
			q.mu.Unlock()
			return
		}
		job := jobs[0]
		jobs[0] = inactiveActivityQueueJob{}
		q.channels[channelID] = jobs[1:]
		q.mu.Unlock()

		completed := ctx.Err() == nil && !runRecovered("inactive_activity_run", func() { job.run(ctx) })
		job.finish(fence, completed)
	}
}

func (j inactiveActivityQueueJob) finish(fence *inactiveActivityFence, completed bool) {
	if !completed && j.abandon != nil {
		runRecovered("inactive_activity_abandon", j.abandon)
	}
	if fence.settle(j.credit) && j.settled != nil {
		runRecovered("inactive_activity_settled", j.settled)
	}
}
