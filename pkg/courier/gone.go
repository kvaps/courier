package courier

import (
	"context"
	"time"

	"github.com/kvaps/courier/pkg/api"
)

// goneEvery is how often open questions are checked against the agents that
// asked them.
const goneEvery = 5 * time.Minute

// goneReason is what a question withdrawn for a removed session says.
const goneReason = "сессия агента удалена, отвечать некому"

// runGone withdraws questions whose agent session no longer exists. Nobody
// can act on an answer to them, and the feed keeps an open question forever,
// so without this a removed agent leaves its post standing in the channel.
func (s *Service) runGone() {
	missing := map[string]bool{}
	tick := time.NewTicker(goneEvery)
	defer tick.Stop()
	for {
		select {
		case <-s.baseCtx.Done():
			return
		case <-tick.C:
		}
		s.withdrawGone(s.baseCtx, missing)
	}
}

// withdrawGone withdraws a question once its session has been missing on two
// checks in a row: a session removed and resumed under the same id in between
// keeps its question.
func (s *Service) withdrawGone(ctx context.Context, missing map[string]bool) {
	convs, _, err := s.conversations.List()
	if err != nil {
		return
	}
	seen := map[string]bool{}
	for i := range convs {
		c := &convs[i]
		q := c.Status.PendingQuestion
		if q == "" || c.Spec.Agent == nil || c.Spec.Agent.Address == "" {
			continue
		}
		sk, err := s.sinkFor(c.Spec.Agent.Sink)
		if err != nil {
			continue
		}
		if _, err := sk.Resolve(ctx, c.Spec.Agent.Address); !api.IsNotFound(err) {
			continue // alive, or the lookup itself failed: nothing is known
		}
		seen[q] = true
		if !missing[q] {
			continue
		}
		if _, err := s.Cancel(ctx, q, goneReason); err != nil {
			s.log.Warn("could not withdraw a question of a removed session", "message", q, "err", err)
			continue
		}
		s.log.Info("withdrew a question of a removed session", "message", q, "agent", c.Spec.Agent.Address)
	}
	for q := range missing {
		delete(missing, q)
	}
	for q := range seen {
		missing[q] = true
	}
}
