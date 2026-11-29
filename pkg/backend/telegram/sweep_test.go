package telegram

import (
	"context"
	"strings"
	"testing"
	"time"
)

func age(tg *Backend, post int, d time.Duration) {
	tg.feed.mu.Lock()
	tg.feed.st.Posts[post].At = time.Now().Add(-d)
	tg.feed.mu.Unlock()
}

// A settled post — no open question, nothing new under it — leaves the feed;
// an open one, a recent one and the board stay.
func TestTheSweepClearsOnlySettledPosts(t *testing.T) {
	tg, stub := connected(t, map[string]any{"chat": "-100123"})
	tg.feed.addPost(50, "conv:a", "") // settled
	tg.feed.addPost(51, "conv:b", "") // still open
	tg.feed.addPost(52, "conv:c", "") // recent
	tg.feed.setBoard(53, "conv:o")
	for _, p := range []int{41, 50, 51, 53} {
		age(tg, p, 13*time.Hour)
	}
	if err := tg.Sweep(context.Background(), map[string]bool{"p51": true, "p41": true}); err != nil {
		t.Fatal(err)
	}
	dels := stub.calledWith("deleteMessage")
	if len(dels) != 1 || dels[0] != "chat_id=-100123&message_id=50" {
		t.Fatalf("deleted = %v", dels)
	}
	if tg.feed.known(50) {
		t.Error("a swept post is still recorded")
	}
	for _, p := range []int{41, 51, 52, 53} {
		if !tg.feed.known(p) {
			t.Errorf("post %d was forgotten", p)
		}
	}
}

// A comment is activity: it keeps its post in the feed.
func TestACommentKeepsItsPostAlive(t *testing.T) {
	tg, _ := connected(t, map[string]any{"chat": "-100123"})
	age(tg, 41, 13*time.Hour)
	tg.feed.touch(41)
	if stale := tg.feed.stale(12*time.Hour, 10*time.Minute, false); len(stale) != 0 {
		t.Errorf("stale = %v", stale)
	}
}

// A question's post leaves soon after it is settled; a note stays for the
// reader to get to.
func TestASettledQuestionLeavesSoonANoteStays(t *testing.T) {
	tg, stub := connected(t, map[string]any{"chat": "-100123"})
	tg.feed.addPost(80, "conv:a", "")
	tg.feed.markQuestion(80)
	tg.feed.addPost(81, "conv:b", "")
	age(tg, 80, 11*time.Minute)
	age(tg, 81, 11*time.Minute)
	if err := tg.Sweep(context.Background(), map[string]bool{}); err != nil {
		t.Fatal(err)
	}
	dels := stub.calledWith("deleteMessage")
	if len(dels) != 1 || dels[0] != "chat_id=-100123&message_id=80" {
		t.Fatalf("deleted = %v", dels)
	}
}

// /clean in the channel clears everything that waits on nobody, now, and the
// command itself; it is not delivered to anyone as a message.
func TestCleanClearsTheFeedNow(t *testing.T) {
	tg, stub := connected(t, map[string]any{"chat": "-100123", "defaultConversation": "orch"})
	tg.feed.addPost(90, "conv:a", "") // fresh, settled
	tg.feed.addPost(91, "conv:b", "") // fresh, open
	if err := tg.Sweep(context.Background(), map[string]bool{"p91": true, "p41": true}); err != nil {
		t.Fatal(err)
	}
	sink := &recordingSink{}
	tg.handle(context.Background(), sink, tgUpdate{Message: &tgMessage{
		MessageID: 40, Date: 1, Text: "/clean", Chat: tgChat{ID: -100456},
		IsAutomaticForward: true, SenderChat: &tgChat{ID: -100123},
		ForwardOrigin: &tgOrigin{Type: "channel", Chat: &tgChat{ID: -100123}, MessageID: 99},
	}})
	dels := waitCalls(t, stub, "deleteMessage", 2)
	got := strings.Join(dels, " ")
	for _, want := range []string{"message_id=90", "message_id=99"} {
		if !strings.Contains(got, want) {
			t.Errorf("not deleted: %s in %v", want, dels)
		}
	}
	for _, keep := range []string{"message_id=91&", "message_id=41&"} {
		if strings.Contains(got+"&", keep) {
			t.Errorf("an open question was deleted: %s", keep)
		}
	}
	if len(sink.inbound()) != 0 {
		t.Errorf("/clean was delivered as a message: %+v", sink.inbound())
	}
}
