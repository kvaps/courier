package courier

import (
	"context"
	"testing"

	"github.com/kvaps/courier/pkg/api"
)

// An agent's end of turn reaches the reviewer with its last words; an agent
// that had no conversation gets one, so it is reachable from the feed.
func TestAStopReachesTheReviewerAndOpensAConversation(t *testing.T) {
	svc, _, sink := withReviewer(t, 600)
	if err := svc.ReportStop(context.Background(), "chan", "fresh123-0000-0000-0000-000000000000", "Готово, PR открыт."); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reviewer to hear of the stop", func() bool {
		for _, d := range sink.got() {
			if contains(d, "[courier stop]") && contains(d, "Готово, PR открыт.") && contains(d, "/sessions/fresh123/letters") {
				return true
			}
		}
		return false
	})
	convs, err := svc.ListConversations()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, c := range convs.Items {
		if c.Spec.Agent != nil && c.Spec.Agent.Address == "fresh123" {
			found = true
		}
	}
	if !found {
		t.Error("no conversation was opened for the session")
	}
}

// The reviewer's own stops are not reported to itself.
func TestTheReviewerIsNotWatched(t *testing.T) {
	svc, _, sink := withReviewer(t, 600)
	if err := svc.ReportStop(context.Background(), "chan", "orch-session", "idle"); err != nil {
		t.Fatal(err)
	}
	for _, d := range sink.got() {
		if contains(d, "[courier stop]") {
			t.Fatalf("the reviewer was told of its own stop: %s", d)
		}
	}
}

// A letter reaches the session's mailbox.
func TestALetterIsDelivered(t *testing.T) {
	svc, _, sink := withReviewer(t, 600)
	if err := svc.Letter("agent-session", "watcher", "Продолжай: допиши тесты."); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the letter", func() bool {
		for _, d := range sink.got() {
			if contains(d, "watcher writes to you") && contains(d, "допиши тесты") {
				return true
			}
		}
		return false
	})
}

// A question that reaches the reader is offered to the advisor.
func TestTheAdvisorHearsOfPublishedQuestions(t *testing.T) {
	svc, _, sink := withReviewer(t, 600)
	ch, _ := svc.channels.Get("chan")
	ch.Spec.Advisor = "adv"
	if _, err := svc.channels.Update(ch); err != nil {
		t.Fatal(err)
	}
	openConv(t, svc, "adv", &api.AgentRef{Sink: "fake", Address: "adv-session"})
	q := ask(t, svc, "a", "ship it?")
	if _, err := svc.Publish(context.Background(), q.Metadata.Name, nil, "watcher"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the advisor to hear of it", func() bool {
		for _, d := range sink.got() {
			if contains(d, "[courier advise]") && contains(d, q.Metadata.Name+"/draft") {
				return true
			}
		}
		return false
	})
}
