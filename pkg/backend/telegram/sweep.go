package telegram

import (
	"context"
	"strings"
	"time"
)

// Sweep deletes posts that have settled: no open question in them and nothing
// written under them for the retention period. Deleting a channel post takes
// its comment thread with it. A post Telegram refuses to delete — older than
// the 48 hours a bot is allowed — is marked kept and left as it is, already
// rewritten as settled.
func (b *Backend) Sweep(ctx context.Context, open map[string]bool) error {
	b.mu.Lock()
	b.open = open
	b.mu.Unlock()
	idle := time.Duration(b.cfg.RetentionHours) * time.Hour
	if idle <= 0 {
		idle = 12 * time.Hour
	}
	b.sweep(ctx, open, idle, settledRetention, false)
	return nil
}

// settledRetention is how long a question's post stays once it is answered
// or withdrawn — long enough for the reader to see that the answer went.
const settledRetention = 10 * time.Minute

// sweep deletes every post past its retention that holds no open question.
func (b *Backend) sweep(ctx context.Context, open map[string]bool, idle, settled time.Duration, withKept bool) int {
	channel, _ := b.chats()
	if channel == 0 {
		return 0
	}
	n := 0
	for _, id := range b.feed.stale(idle, settled, withKept) {
		if open[postRef("", id).ID] {
			continue
		}
		if err := b.api.deleteMessage(ctx, channel, id); err != nil {
			d := strings.ToLower(err.Error())
			if strings.Contains(d, "not found") {
				b.feed.forget(id) // already gone, by hand
				continue
			}
			// Older than a bot may delete: the channel's owner still can.
			if b.hear != nil {
				if oerr := b.hear.deleteAsOwner(ctx, channel, []int{id}); oerr == nil {
					b.logger().Info("swept a settled post as the channel's owner", "post", id)
					b.feed.forget(id)
					n++
					continue
				} else {
					err = oerr
				}
			}
			b.logger().Info("a settled post could not be deleted; keeping it", "post", id, "err", err)
			b.feed.keep(id)
			continue
		}
		b.logger().Info("swept a settled post", "post", id)
		b.feed.forget(id)
		n++
	}
	return n
}

// clean is the reader's /clean: every post without an open question leaves
// the feed now, whatever its age. Open questions and the board stay.
func (b *Backend) clean(ctx context.Context) int {
	b.mu.RLock()
	open := b.open
	b.mu.RUnlock()
	return b.sweep(ctx, open, 0, 0, true)
}
