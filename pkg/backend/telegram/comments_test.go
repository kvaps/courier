package telegram

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/kvaps/courier/pkg/backend"
)

func waitCalls(t *testing.T, stub *botStub, method string, n int) []string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := stub.calledWith(method); len(got) >= n {
			out := make([]string, len(got))
			for i, g := range got {
				out[i], _ = url.QueryUnescape(g)
			}
			return out
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s was called fewer than %d times: %v", method, n, stub.calledWith(method))
	return nil
}

// Once a post's copy exists, the post gets a button into its comment thread,
// below any buttons of its own.
func TestEveryPostGetsACommentButton(t *testing.T) {
	tg, stub := connected(t, map[string]any{"chat": "-100123"})
	tg.feed.addPost(60, "conv:a", "")
	tg.feed.setMarkup(60, `{"inline_keyboard":[[{"text":"Да","callback_data":"c1"}]]}`)
	tg.handle(context.Background(), &recordingSink{}, tgUpdate{Message: &tgMessage{
		MessageID: 77, Chat: tgChat{ID: -100456}, IsAutomaticForward: true, SenderChat: &tgChat{ID: -100123},
		ForwardOrigin: &tgOrigin{Type: "channel", Chat: &tgChat{ID: -100123}, MessageID: 60},
	}})
	got := waitCalls(t, stub, "editMessageReplyMarkup", 1)[0]
	for _, want := range []string{"message_id=60", `"callback_data":"c1"`, "https://t.me/c/456/77?thread=77", commentLabel} {
		if !strings.Contains(got, want) {
			t.Errorf("markup is missing %q: %s", want, got)
		}
	}
}

// A settled post loses its own buttons but keeps the comment button, so the
// outcome can still be disputed under it.
func TestASettledPostKeepsOnlyTheCommentButton(t *testing.T) {
	tg, stub := connected(t, map[string]any{"chat": "-100123"})
	tg.feed.setMarkup(41, `{"inline_keyboard":[[{"text":"Да","callback_data":"c1"}]]}`)
	if err := tg.Edit(context.Background(), backend.MessageRef{ID: "p41"}, "✓ answered"); err != nil {
		t.Fatal(err)
	}
	got := waitCalls(t, stub, "editMessageReplyMarkup", 1)[0]
	if strings.Contains(got, "callback_data") || !strings.Contains(got, "?thread=7") {
		t.Errorf("markup after settling = %s", got)
	}
}

// Settling the draft rewrites the post's advice block and keeps the question;
// answering the question keeps the advice block.
func TestEditingTheDraftOrTheQuestionKeepsTheOther(t *testing.T) {
	tg, stub := connected(t, map[string]any{"chat": "-100123"})
	tg.feed.setText(41, "Ship it?")
	tg.feed.setAdvice(41, "🧭 мой вывод", "мой вывод: да")
	if err := tg.Edit(context.Background(), backend.MessageRef{ID: "d41"}, "✓ kvaps chose «Да»"); err != nil {
		t.Fatal(err)
	}
	if err := tg.Edit(context.Background(), backend.MessageRef{ID: "p41"}, "✓ answered: да\n\nShip it?"); err != nil {
		t.Fatal(err)
	}
	edits := stub.calledWith("editMessageText")
	last, _ := url.QueryUnescape(edits[len(edits)-1])
	last = strings.NewReplacer(`\u003c`, "<", `\u003e`, ">").Replace(last)
	for _, want := range []string{"✓ answered: да", "<details><summary>🧭 ✓ kvaps chose «Да»"} {
		if !strings.Contains(last, want) {
			t.Errorf("the post is missing %q: %s", want, last)
		}
	}
}

// A comment under a post shows on its button as a count, the way Telegram's
// own comment bar would.
func TestTheCommentButtonCountsComments(t *testing.T) {
	tg, stub := connected(t, map[string]any{"chat": "-100123"})
	sink := &recordingSink{}
	for i := 0; i < 2; i++ {
		tg.handle(context.Background(), sink, tgUpdate{Message: &tgMessage{
			MessageID: 200 + i, ThreadID: 7, Date: 1, Text: "мнение",
			From: &tgUser{ID: 11}, Chat: tgChat{ID: -100456},
		}})
	}
	marks := waitCalls(t, stub, "editMessageReplyMarkup", 2)
	found := false
	for _, m := range marks {
		if strings.Contains(m, "Обсуждение · 2") {
			found = true
		}
	}
	if !found {
		t.Errorf("the button does not show two comments: %v", marks)
	}
}
