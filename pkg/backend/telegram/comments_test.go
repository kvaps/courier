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
