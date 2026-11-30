package telegram

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/kvaps/courier/pkg/api"
	"github.com/kvaps/courier/pkg/backend"
)

// Backoff bounds for the poll loop. A conflict is treated as recoverable: the
// other poller may be a process that is about to exit, and a backend that gave
// up on the first 409 would stay deaf until somebody noticed.
const (
	backoffMin = 2 * time.Second
	backoffMax = 60 * time.Second
	// conflictGrace is how many conflicts in a row are taken as a handover
	// rather than a rival. Restarting the daemon produces one or two: the
	// process being replaced still holds a long poll open, and Telegram takes a
	// moment to notice the connection is gone. Reporting that as a failed
	// channel trains the operator to ignore the message that matters — the
	// other poller that never goes away. Past this count the channel goes
	// Failed exactly as before, about six seconds in.
	conflictGrace = 3
)

// Run consumes inbound Telegram traffic until ctx is cancelled.
func (b *Backend) Run(ctx context.Context, sink backend.Sink) error {
	log := b.logger()

	offset, err := b.startOffset(ctx)
	if err != nil {
		log.Warn("could not establish a starting offset", "err", err)
	}

	sink.SetStatus(ctx, b.channel, api.PhaseReady, "")
	backoff := backoffMin
	conflicts := 0

	for ctx.Err() == nil {
		ups, err := b.api.getUpdates(ctx, offset, b.cfg.PollTimeout)
		if err != nil {
			if ctx.Err() != nil {
				// Shutdown cancelled the poll; that is a clean stop, not a
				// transport failure worth reporting as one.
				return nil //nolint:nilerr // ctx cancellation is the caller's own doing
			}
			if isConflict(err) {
				conflicts++
				if msg, failed := conflictReport(conflicts); failed {
					log.Error("getUpdates conflict", "count", conflicts, "retry_in", backoff)
					sink.SetStatus(ctx, b.channel, api.PhaseFailed, msg)
				} else {
					log.Info("getUpdates conflict; waiting for the previous poller to let go",
						"count", conflicts, "retry_in", backoff)
				}
			} else {
				log.Warn("getUpdates failed", "err", err, "retry_in", backoff)
				sink.SetStatus(ctx, b.channel, api.PhaseFailed, err.Error())
			}
			if !sleepCtx(ctx, backoff) {
				return nil
			}
			backoff = min(backoff*2, backoffMax)
			continue
		}
		if backoff != backoffMin || conflicts > 0 {
			sink.SetStatus(ctx, b.channel, api.PhaseReady, "")
		}
		backoff, conflicts = backoffMin, 0

		for _, up := range ups {
			offset = up.UpdateID + 1
			b.handle(ctx, sink, up)
			if err := b.saveOffset(offset); err != nil {
				log.Warn("could not persist the update offset", "err", err)
			}
		}
	}
	return nil
}

// conflictReport decides how a run of getUpdates conflicts should be reported.
//
// The two cases look identical on the wire and could not be less alike in
// meaning. A restart produces a conflict or two while the process being
// replaced lets go of its long poll, and it clears itself. A second poller that
// is there to stay — the Claude Code Telegram plugin, most often — produces one
// every time, and it is the failure that looks like an outage and is not: the
// daemon keeps sending, the posts keep appearing, and replies simply never arrive.
//
// So the first few are quiet and the rest are loud. Calling a handover a failed
// channel is how an operator learns to scroll past the message that matters.
func conflictReport(count int) (message string, failed bool) {
	if count < conflictGrace {
		return "", false
	}
	return "another process is polling this bot token — Telegram allows exactly one. " +
		"Give courier its own bot, or stop the other poller", true
}

// handle turns one update into an inbound message or a button press, dropping
// everything that is not a person acting under one of courier's posts.
func (b *Backend) handle(ctx context.Context, sink backend.Sink, up tgUpdate) {
	if up.CallbackQuery != nil {
		b.handlePress(ctx, sink, up.CallbackQuery)
		return
	}
	log := b.logger()
	msg := up.Message
	channel, group := b.chats()
	if msg == nil || msg.Chat.ID != group || group == 0 {
		return
	}
	// The discussion group's copy of a post: the only link between a post and
	// the replies that will be written under it.
	var thread string
	ownPost := 0 // the reader's own channel post this copy is of, if it is one
	if msg.IsAutomaticForward {
		o := msg.ForwardOrigin
		if o == nil || o.Chat == nil || o.Chat.ID != channel || o.MessageID <= 0 {
			return
		}
		if !b.feed.known(o.MessageID) && b.sending.Load() > 0 {
			b.feed.waitPost(ctx, o.MessageID, 5*time.Second)
		}
		if b.feed.known(o.MessageID) {
			b.feed.sawCopy(o.MessageID, msg.MessageID)
			go b.showCommentButton(ctx, o.MessageID)
			return
		}
		// /clean written in the channel: a command, not a conversation.
		if isClean(msg.body()) {
			go b.runClean(ctx, o.MessageID)
			return
		}
		// A post courier did not write: the reader starting a conversation of
		// their own. It goes to the default conversation, and so does every
		// reply under it.
		if b.cfg.DefaultConversation == "" {
			return
		}
		thread = "conv:" + b.cfg.DefaultConversation
		ownPost = o.MessageID
		b.feed.addPost(o.MessageID, thread, "")
		b.feed.sawCopy(o.MessageID, msg.MessageID)
		go b.showCommentButton(ctx, o.MessageID)
	}
	if msg.isService() {
		return
	}

	author, authorID := "admin", "chat:"+strconv.FormatInt(channel, 10)
	under := 0 // the post this comment is under
	if thread == "" {
		var ok bool
		if author, authorID, ok = b.sender(msg, channel, group); !ok {
			return
		}
		root := msg.ThreadID
		if root == 0 && msg.ReplyTo != nil {
			root = msg.ReplyTo.MessageID
		}
		t, post, known := b.feed.threadOfCopy(root)
		if !known {
			log.Warn("a message outside any post's comments", "message", msg.MessageID, "thread", msg.ThreadID)
			b.replyIn(ctx, msg.MessageID, "Не понял, к какому посту это. Ответь в комментариях под нужным постом — так ответ попадёт тому агенту, чей это вопрос. Чтобы начать новый разговор, напиши пост в канал.")
			return
		}
		thread = t
		under = post
		b.feed.touch(post)
		b.feed.addComments(post, 1)
		go b.showCommentButton(ctx, post)
	}
	ref := backend.ThreadRef(thread)

	files := b.download(ctx, msg, thread)
	text := msg.body()
	spoken := false
	// A voice message carries words, and the words are the whole of it. An agent
	// has no ears, so the audio is turned into text here or the message does not
	// travel at all — handing over the path to an .oga nobody can open would be
	// a delivery in name only.
	if msg.Voice != nil && text == "" {
		heard, ok := b.listen(ctx, msg)
		if !ok {
			return // the person has been told; there are no words to carry
		}
		text, spoken = heard, true
		if ownPost > 0 {
			b.showHeard(ctx, ownPost, heard)
		}
	}
	if text == "" && len(files) == 0 {
		return // a sticker, or something with no content to carry
	}

	var underRef backend.MessageRef
	if under > 0 {
		underRef = postRef(ref, under)
	}
	sink.Receive(ctx, b.channel, backend.Inbound{
		Thread:   ref,
		Under:    underRef,
		Ref:      commentRef(ref, msg.MessageID),
		Author:   author,
		AuthorID: authorID,
		Text:     text,
		Spoken:   spoken,
		At:       time.Unix(msg.Date, 0).UTC(),
		Files:    files,
	})
}

// sender decides who wrote a message and whether they may drive an agent.
//
// Someone writing as the group or as the channel is an administrator — nobody
// else can — so that is accepted without an allow-list entry: the reader of
// this feed usually comments anonymously, and Telegram then reports the
// sender as a bot named GroupAnonymousBot. Any other bot is dropped, and a
// person must be on the allow-list when one is configured.
func (b *Backend) sender(msg *tgMessage, channel, group int64) (author, id string, ok bool) {
	if sc := msg.SenderChat; sc != nil {
		if sc.ID == group || sc.ID == channel {
			return "admin (" + sc.Title + ")", "chat:" + strconv.FormatInt(sc.ID, 10), true
		}
		return "", "", false
	}
	if msg.From == nil || msg.From.IsBot {
		return "", "", false
	}
	if len(b.allow) > 0 && !b.allow[msg.From.ID] {
		b.logger().Warn("refusing a message from a sender not in allowFrom", "from", msg.From.ID)
		return "", "", false
	}
	return msg.From.label(), strconv.FormatInt(msg.From.ID, 10), true
}

// listen turns a voice message into words, or tells the person why it could not.
//
// The message is named to the transcriber the way the transport names it — this
// chat, this message id — and never by anything read out of the audio. Which
// agent an answer belongs to is decided by the post it was spoken under, and a
// recognised word must not be able to change that.
//
// Every failure ends in the thread rather than in the log alone. The person who
// spoke is the only one who can do anything about any of it, and a voice message
// that vanishes silently is the worst of the available outcomes: they believe
// they have answered.
func (b *Backend) listen(ctx context.Context, msg *tgMessage) (string, bool) {
	log := b.logger()
	if b.hear == nil {
		log.Warn("a voice message arrived but this channel has no transcription configured", "message", msg.MessageID)
		b.replyIn(ctx, msg.MessageID, "🎤 I cannot turn voice into words on this channel — please write it out.")
		return "", false
	}

	_, group := b.chats()
	started := time.Now()
	res, err := b.hear.heard(ctx, group, msg.MessageID)
	if err != nil {
		log.Error("could not transcribe a voice message", "message", msg.MessageID, "err", err)
		b.replyIn(ctx, msg.MessageID, "🎤 could not transcribe that — please write it out.")
		return "", false
	}
	if res.Status != transcribedOK || strings.TrimSpace(res.Text) == "" {
		log.Warn("a voice message came back without words", "message", msg.MessageID, "status", res.Status)
		b.replyIn(ctx, msg.MessageID, "🎤 "+res.why()+".")
		return "", false
	}
	log.Info("transcribed a voice message", "message", msg.MessageID, "status", res.Status,
		"took", time.Since(started).Round(time.Millisecond))
	return strings.TrimSpace(res.Text), true
}

// captionMax is Telegram's cap on a media caption.
const captionMax = 1024

// showHeard puts what a voice post was heard as under the voice itself, so the
// reader sees — in the feed, without opening anything — the words the agent
// was actually given. Best-effort: the words have already gone on.
func (b *Backend) showHeard(ctx context.Context, post int, heard string) {
	caption := "🎤 " + heard
	if r := []rune(caption); len(r) > captionMax {
		caption = string(r[:captionMax-1]) + "…"
	}
	channel, _ := b.chats()
	if err := b.api.editMessageCaption(ctx, channel, post, caption); err != nil {
		b.logger().Warn("could not show a voice post's words under it", "post", post, "err", err)
	}
}

// replyIn answers a message where the person is looking — a reply to it, so it
// lands in the same comment thread. Best-effort: it is how they are told
// something went wrong, and failing to tell them is worth a log line only.
func (b *Backend) replyIn(ctx context.Context, messageID int, text string) {
	_, group := b.chats()
	if _, err := b.api.sendMessage(ctx, group, 0, text, messageID, "", true); err != nil {
		b.logger().Warn("could not tell the reader something", "err", err)
	}
}

// toastMax is Telegram's cap on the text shown over a pressed button.
const toastMax = 200

// handlePress turns a tap into a press the daemon can act on, and tells the
// person what their tap did.
//
// The allow-list is checked here and not only on written messages. A press is
// the other way to drive an agent, and it arrives as its own update type with
// its own sender: an allow-list that covers only messages would let anybody who
// can see the group close another person's question with one tap. The group is
// two people today, which is exactly the kind of fact that stops being true
// without anybody revisiting the code that assumed it.
func (b *Backend) handlePress(ctx context.Context, sink backend.Sink, cq *tgCallbackQuery) {
	log := b.logger()
	if cq.From == nil || cq.From.IsBot || cq.Message == nil {
		return
	}
	channel, group := b.chats()
	if cq.Data == cleanData {
		b.pressClean(ctx, cq)
		return
	}
	var (
		ref   backend.ThreadRef
		mref  backend.MessageRef
		known bool
	)
	switch cq.Message.Chat.ID {
	case channel:
		var t string
		t, known = b.feed.threadOfPost(cq.Message.MessageID)
		ref = backend.ThreadRef(t)
		mref = postRef(ref, cq.Message.MessageID)
	case group:
		root := cq.Message.ThreadID
		if root == 0 && cq.Message.ReplyTo != nil {
			root = cq.Message.ReplyTo.MessageID
		}
		var t string
		t, _, known = b.feed.threadOfCopy(root)
		ref = backend.ThreadRef(t)
		mref = commentRef(ref, cq.Message.MessageID)
	}
	if !known {
		// Not ours to act on, but the clock is spinning on somebody's button.
		b.answerPress(ctx, cq.ID, "", false)
		return
	}
	if len(b.allow) > 0 && !b.allow[cq.From.ID] {
		log.Warn("refusing a button press from a sender not in allowFrom", "from", cq.From.ID)
		b.answerPress(ctx, cq.ID, "This is not yours to answer.", true)
		return
	}

	// Logged on arrival, before the daemon decides anything. A press is the one
	// inbound event that leaves no trace in the chat when it goes wrong — the
	// message it was on looks the same either way — so the log is the only place
	// anyone can find out that it happened at all.
	log.Info("button press", "from", cq.From.label(), "thread", ref, "message", cq.Message.MessageID)

	res, err := sink.Press(ctx, b.channel, backend.Press{
		Thread:   ref,
		Message:  mref,
		Choice:   cq.Data,
		Author:   cq.From.label(),
		AuthorID: strconv.FormatInt(cq.From.ID, 10),
		At:       time.Now().UTC(),
	})
	toast, alert := res.Toast, res.Alert
	if err != nil {
		log.Warn("a button press was refused", "from", cq.From.ID, "err", err)
		toast, alert = err.Error(), true
	}
	log.Debug("acknowledging a button press", "from", cq.From.label(), "toast", toast, "alert", alert)
	b.answerPress(ctx, cq.ID, toast, alert)
}

// answerPress closes the spinner Telegram puts on a pressed button. It is
// best-effort: the decision is already recorded, and failing to draw the
// acknowledgement must not look like a failure to take the answer.
func (b *Backend) answerPress(ctx context.Context, id, text string, alert bool) {
	if r := []rune(text); len(r) > toastMax {
		text = string(r[:toastMax-1]) + "…"
	}
	if err := b.api.answerCallbackQuery(ctx, id, text, alert); err != nil {
		b.logger().Warn("could not acknowledge a button press", "err", err)
	}
}

// download fetches whatever the person attached, into the daemon's inbox.
//
// A file that cannot be fetched is logged and skipped rather than failing the
// whole message: the caption may be the important half, and an agent that gets
// the words without the screenshot is better off than one that gets neither.
func (b *Backend) download(ctx context.Context, msg *tgMessage, thread string) []api.Attachment {
	wanted := attached(msg)
	if len(wanted) == 0 {
		return nil
	}
	if b.inboxDir == "" {
		b.logger().Warn("dropping attachments: this channel has no inbox directory")
		return nil
	}
	dir := filepath.Join(b.inboxDir, sanitiseSegment(thread))

	out := make([]api.Attachment, 0, len(wanted))
	for _, w := range wanted {
		path, size, err := b.api.fetch(ctx, w.FileID, w.FileName, dir)
		if err != nil {
			b.logger().Error("could not fetch an attachment", "name", w.FileName, "err", err)
			continue
		}
		out = append(out, api.Attachment{
			Path:      path,
			Name:      displayName(w, path),
			Size:      size,
			MediaType: guessMediaType(path, w.MimeType),
			Ref:       w.UniqueID,
		})
	}
	return out
}

// attached flattens whatever file-bearing fields an update carries into one
// list. A photo arrives as several renditions of the same image; only the
// largest is worth having, since the smaller ones are Telegram's thumbnails.
func attached(msg *tgMessage) []tgFile {
	var out []tgFile
	if msg.Document != nil {
		out = append(out, *msg.Document)
	}
	// Voice is deliberately absent. It is the one attachment whose bytes are not
	// the content — the content is what was said — so it is transcribed rather
	// than downloaded, and a copy of the audio on disk would be a file nothing
	// ever opens. An audio file sent as a file is a different thing and stays.
	for _, f := range []*tgFile{msg.Video, msg.Audio} {
		if f != nil {
			out = append(out, *f)
		}
	}
	if len(msg.Photo) > 0 {
		best := msg.Photo[0]
		for _, p := range msg.Photo[1:] {
			if p.FileSize > best.FileSize {
				best = p
			}
		}
		out = append(out, tgFile{
			FileID:   best.FileID,
			UniqueID: best.UniqueID,
			FileName: fmt.Sprintf("photo-%dx%d.jpg", best.Width, best.Height),
			MimeType: "image/jpeg",
			FileSize: best.FileSize,
		})
	}
	return out
}

func displayName(f tgFile, path string) string {
	if n := strings.TrimSpace(f.FileName); n != "" {
		return filepath.Base(n)
	}
	return filepath.Base(path)
}

// sanitiseSegment keeps a thread id usable as one path segment. The id is a
// number today, but it comes off the wire, and this path is created on disk.
func sanitiseSegment(s string) string {
	if s == "" {
		return "general"
	}
	out := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, s)
	if out == "" || strings.Trim(out, "_") == "" {
		return "thread"
	}
	return out
}

// startOffset decides where inbound reading begins.
//
// Telegram holds undelivered updates for 24 hours, so a first start from zero
// would drain a day of group chatter and push all of it into live agents as if
// it had just been said. Instead the newest pending update is fetched and
// everything up to it is acknowledged unread: the channel starts at "now". A
// channel that has run before keeps its saved offset, so a message sent while
// the daemon was down is still delivered.
func (b *Backend) startOffset(ctx context.Context) (int64, error) {
	if off, ok := b.loadOffset(); ok {
		b.logger().Info("resuming inbound", "offset", off)
		return off, nil
	}
	ups, err := b.api.getUpdates(ctx, -1, 0)
	if err != nil {
		return 0, err
	}
	if len(ups) == 0 {
		return 0, nil
	}
	off := ups[len(ups)-1].UpdateID + 1
	b.logger().Info("first start: skipping the Telegram backlog", "offset", off)
	return off, b.saveOffset(off)
}

func (b *Backend) offsetPath() string {
	if b.stateDir == "" {
		return ""
	}
	return filepath.Join(b.stateDir, "offset")
}

func (b *Backend) loadOffset() (int64, bool) {
	p := b.offsetPath()
	if p == "" {
		return 0, false
	}
	raw, err := os.ReadFile(p) //nolint:gosec // path inside the daemon's own state directory
	if err != nil {
		return 0, false
	}
	off, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil || off <= 0 {
		return 0, false
	}
	return off, true
}

func (b *Backend) saveOffset(off int64) error {
	p := b.offsetPath()
	if p == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatInt(off, 10)), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// isClean reports the reader's /clean command.
func isClean(text string) bool {
	t := strings.TrimSpace(text)
	return t == "/clean" || strings.HasPrefix(t, "/clean@")
}

// runClean clears the feed of everything that waits on nobody and removes the
// command itself, so the feed is left with only what still needs the reader.
func (b *Backend) runClean(ctx context.Context, commandPost int) {
	n := b.clean(ctx)
	channel, _ := b.chats()
	if err := b.api.deleteMessage(ctx, channel, commandPost); err != nil {
		b.logger().Warn("could not remove the /clean post", "err", err)
	}
	b.logger().Info("cleaned the feed on request", "removed", n)
}

// pressClean is the board's clean button: the same as writing /clean, for the
// person the channel lets drive it.
func (b *Backend) pressClean(ctx context.Context, cq *tgCallbackQuery) {
	if len(b.allow) > 0 && !b.allow[cq.From.ID] {
		b.answerPress(ctx, cq.ID, "This is not yours to clean.", true)
		return
	}
	n := b.clean(ctx)
	b.logger().Info("cleaned the feed from the board", "by", cq.From.label(), "removed", n)
	toast := "Нечего убирать: все посты ещё ждут ответа."
	if n > 0 {
		toast = fmt.Sprintf("Убрано постов: %d", n)
	}
	b.answerPress(ctx, cq.ID, toast, false)
}
