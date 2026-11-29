package telegram

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// A channel post that carries any buttons of its own loses Telegram's "Leave a
// comment" bar: the client draws the keyboard in its place. So every post gets
// a button of courier's own that opens its comment thread — the reader can
// always write their own words, under any post, whatever else is offered.
//
// The thread's link needs the id of the post's copy in the discussion group,
// which only exists once Telegram has made it; the button is therefore added
// by an edit right after the copy arrives, and put back after every edit that
// clears a post's buttons.

const commentLabel = "💬 Ответить / обсудить"

// commentURL is a t.me link into a post's comment thread.
func commentURL(group int64, copyID int) string {
	short := strings.TrimPrefix(strconv.FormatInt(group, 10), "-100")
	c := strconv.Itoa(copyID)
	return "https://t.me/c/" + short + "/" + c + "?thread=" + c
}

// commentButtonLabel is the button's text: the count once there is one, the
// way Telegram's own bar reads «5 comments».
func commentButtonLabel(n int) string {
	if n <= 0 {
		return commentLabel
	}
	return fmt.Sprintf("💬 Обсуждение · %d", n)
}

// withCommentButton appends the comment button below a post's own buttons.
func withCommentButton(markup string, group int64, copyID, count int) string {
	var kb struct {
		Rows [][]map[string]string `json:"inline_keyboard"`
	}
	if markup != "" {
		_ = json.Unmarshal([]byte(markup), &kb)
	}
	kb.Rows = append(kb.Rows, []map[string]string{{"text": commentButtonLabel(count), "url": commentURL(group, copyID)}})
	raw, _ := json.Marshal(kb)
	return string(raw)
}

// showCommentButton (re)draws a post's buttons with the comment button under
// them. Best-effort: a post without it still works, it is only harder to reach
// the thread from.
func (b *Backend) showCommentButton(ctx context.Context, post int) {
	channel, group := b.chats()
	if post == b.feed.boardPost() {
		// The board carries the reader's clean-up lever instead: it is the
		// one post always in view, pinned.
		if err := b.api.editMessageReplyMarkup(ctx, channel, post, cleanMarkup); err != nil &&
			!strings.Contains(strings.ToLower(err.Error()), "not modified") {
			b.logger().Warn("could not put the clean button on the board", "err", err)
		}
		return
	}
	markup, copyID, ok := b.feed.buttonsOf(post)
	if !ok || copyID == 0 {
		return
	}
	if err := b.api.editMessageReplyMarkup(ctx, channel, post, withCommentButton(markup, group, copyID, b.feed.comments(post))); err != nil {
		if !strings.Contains(strings.ToLower(err.Error()), "not modified") {
			b.logger().Warn("could not add the comment button", "post", post, "err", err)
		}
	}
}

// cleanData is the board's clean button: a handle courier answers itself
// rather than one standing for a drafted answer.
const cleanData = "courier:clean"

var cleanMarkup = `{"inline_keyboard":[[{"text":"🧹 Clean","callback_data":"` + cleanData + `"}]]}`
