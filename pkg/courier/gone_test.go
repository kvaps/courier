package courier

import (
	"context"
	"testing"

	"github.com/kvaps/courier/pkg/api"
)

// A question whose agent session was removed is withdrawn, but only once the
// session has been missing on two checks in a row.
func TestQuestionsOfRemovedSessionsAreWithdrawn(t *testing.T) {
	svc, _, sink := newService(t)
	openConv(t, svc, "a", &api.AgentRef{Sink: "fake", Address: "s1"})
	q := ask(t, svc, "a", "ship it?")
	missing := map[string]bool{}
	phase := func() api.Phase {
		m, err := svc.messages.Get(q.Metadata.Name)
		if err != nil {
			t.Fatal(err)
		}
		return m.Status.Phase
	}

	svc.withdrawGone(context.Background(), missing)
	if phase() == api.PhaseCancelled {
		t.Fatal("withdrawn while the session was alive")
	}

	sink.mu.Lock()
	sink.gone = map[string]bool{"s1": true}
	sink.mu.Unlock()
	svc.withdrawGone(context.Background(), missing)
	if phase() == api.PhaseCancelled {
		t.Fatal("withdrawn on the first check: a session resumed in between would lose its question")
	}
	svc.withdrawGone(context.Background(), missing)
	if phase() != api.PhaseCancelled {
		t.Fatalf("phase = %s, want Cancelled", phase())
	}
}

// A session that is missing once and back on the next check keeps its question.
func TestAResumedSessionKeepsItsQuestion(t *testing.T) {
	svc, _, sink := newService(t)
	openConv(t, svc, "a", &api.AgentRef{Sink: "fake", Address: "s1"})
	q := ask(t, svc, "a", "ship it?")
	missing := map[string]bool{}
	for _, gone := range []bool{true, false, true} {
		sink.mu.Lock()
		sink.gone = map[string]bool{"s1": gone}
		sink.mu.Unlock()
		svc.withdrawGone(context.Background(), missing)
	}
	m, err := svc.messages.Get(q.Metadata.Name)
	if err != nil {
		t.Fatal(err)
	}
	if m.Status.Phase == api.PhaseCancelled {
		t.Fatal("a session that came back lost its question")
	}
}
