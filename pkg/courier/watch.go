package courier

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/kvaps/courier/pkg/agent"
	"github.com/kvaps/courier/pkg/api"
)

// The watch is the reviewer's other job: every time an agent's turn ends, the
// reviewer is told, with the agent's last words, and decides what the stop
// was — a question for the operator, finished work, or an agent that stopped
// when it should have kept going. courier only carries the event; the
// judgement is the reviewer's.

const sessionSink = "claude"

// ReportStop hands an agent's end of turn to the channel's reviewer. A session
// with no conversation yet gets one, so every agent is reachable from the feed
// without anyone opening a thread for it by hand.
func (s *Service) ReportStop(ctx context.Context, channel, session, last string) error {
	ch, err := s.channels.Get(channel)
	if err != nil {
		return err
	}
	if ch.Spec.Reviewer == "" {
		return nil
	}
	rev, err := s.conversations.Get(ch.Spec.Reviewer)
	if err != nil {
		return api.NewInvalid("channel %s names reviewer %q, which is not a conversation: %v", channel, ch.Spec.Reviewer, err)
	}
	if rev.Spec.Agent == nil || rev.Spec.Closed {
		return nil // nobody to tell
	}
	short := shortSession(session)
	if short == rev.Spec.Agent.Address || (ch.Spec.Advisor != "" && s.addressOf(ch.Spec.Advisor) == short) {
		return nil // the reviewer and the advisor are not watched
	}
	// The rest runs on the daemon's lifetime: finding the session's name asks
	// the claude CLI, which is slow when the whole fleet stops at once, and the
	// hook that reported the stop must not be held up by it.
	s.background(func() {
		bctx, cancel := context.WithTimeout(s.baseCtx, 2*time.Minute)
		defer cancel()
		conv, err := s.conversationFor(bctx, channel, short, rev.Spec.Agent.Sink)
		if err != nil {
			s.log.Error("could not open a conversation for a stopped session", "session", short, "err", err)
			return
		}
		s.tellStop(rev, conv, short, last)
	})
	return nil
}

func (s *Service) tellStop(rev, conv *api.Conversation, short, last string) {
	text := fmt.Sprintf(`[courier stop] %q (session %s, conversation %s) ended its turn. Its last message:

%s

Decide what this stop is and act — do not answer the operator's questions yourself:
- it asks the operator something and cannot go on without it: publish it in the feed, with the context the operator needs to answer cold (what this is, what happened, what is needed, the agent's proposal and the cost of being wrong; a table or before/after where it fits):
  curl -sX POST localhost:7717/api/v1/messages -d '{"spec":{"conversation":"%s","direction":"Outbound","awaitReply":true,"body":{"context":"…","question":"…","proposal":"…","details":"…"}}}'
- it stopped although it could go on (asked permission for something it can decide, reported progress mid-task, waits on something it can do itself): wake it with what to do next:
  curl -sX POST localhost:7717/api/v1/sessions/%s/letters -d '{"text":"Продолжай: …","from":"watcher"}'
- it reports the work finished: tell the orchestrator in one line so it can check the card and decide what is next.
- it is waiting on its own background work, or the stop needs nothing: do nothing.`,
		conv.Spec.Title, short, conv.Metadata.Name, strings.TrimSpace(last), conv.Metadata.Name, short)
	s.deliverTo(rev, text)
}

// Letter puts a message in an agent session's mailbox, waking it if needed —
// how the reviewer tells an agent that stopped too early to carry on.
func (s *Service) Letter(session, from, text string) error {
	text = strings.TrimSpace(text)
	if text == "" {
		return api.NewInvalid("a letter needs words")
	}
	if from == "" {
		from = "courier"
	}
	short := shortSession(session)
	body := fmt.Sprintf("[courier] %s writes to you:\n\n%s", from, text)
	s.background(func() {
		ctx, cancel := context.WithTimeout(s.baseCtx, 3*time.Minute)
		defer cancel()
		sk, err := s.sinkFor(s.sinkOf(short))
		if err != nil {
			s.log.Error("cannot reach the session sink", "err", err)
			return
		}
		if _, err := sk.Deliver(ctx, short, agent.Message{Text: body}); err != nil {
			s.log.Error("could not deliver a letter", "session", short, "from", from, "err", err)
			return
		}
		s.log.Info("letter delivered", "session", short, "from", from)
	})
	return nil
}

// adviseOn tells the channel's advisor about a question that reached the
// reader, so it can offer an answer under it.
func (s *Service) adviseOn(conv *api.Conversation, m *api.Message) {
	ch, err := s.channels.Get(conv.Spec.Channel)
	if err != nil || ch.Spec.Advisor == "" || ch.Spec.Advisor == conv.Metadata.Name {
		return
	}
	adv, err := s.conversations.Get(ch.Spec.Advisor)
	if err != nil || adv.Spec.Agent == nil || adv.Spec.Closed {
		return
	}
	text := fmt.Sprintf(`[courier advise] A question from %q is now in front of the operator:

%s

If what you know settles it or narrows it, offer an answer under the post — the operator answers, not you. Label how you know it: «решено раньше» with the decisions.md line, «мой вывод» with the condition under which it is wrong, or say nothing if you do not know:
  curl -sX POST localhost:7717/api/v1/messages/%s/draft -d '{"draftedBy":"orchestrator","text":"мой вывод: … Неверно, если …","choices":[{"id":"a","label":"<2-3 слова>","answer":"<полный ответ агенту>"}]}'`,
		conv.Spec.Title, m.Spec.Body.Render("", false), m.Metadata.Name)
	s.background(func() { s.deliverTo(adv, text) })
}

func (s *Service) deliverTo(to *api.Conversation, text string) {
	ctx, cancel := context.WithTimeout(s.baseCtx, 3*time.Minute)
	defer cancel()
	sk, err := s.sinkFor(to.Spec.Agent.Sink)
	if err != nil {
		s.log.Error("cannot reach an agent", "conversation", to.Metadata.Name, "err", err)
		return
	}
	if _, err := sk.Deliver(ctx, to.Spec.Agent.Address, agent.Message{Text: text, Conversation: to.Metadata.Name}); err != nil {
		s.log.Error("could not deliver to an agent", "conversation", to.Metadata.Name, "err", err)
	}
}

func (s *Service) addressOf(conversation string) string {
	c, err := s.conversations.Get(conversation)
	if err != nil || c.Spec.Agent == nil {
		return ""
	}
	return c.Spec.Agent.Address
}

// conversationFor finds the open conversation bound to a session, or opens one.
func (s *Service) conversationFor(ctx context.Context, channel, short, sinkKind string) (*api.Conversation, error) {
	items, _, err := s.conversations.List()
	if err != nil {
		return nil, err
	}
	for i := range items {
		c := items[i]
		if c.Spec.Channel == channel && !c.Spec.Closed && c.Spec.Agent != nil && c.Spec.Agent.Address == short {
			return &c, nil
		}
	}
	title := short
	// Sessions on this machine are reached the way the reviewer is.
	if sk, err := s.sinkFor(sinkKind); err == nil {
		if t, rerr := sk.Resolve(ctx, short); rerr == nil && t.Name != "" {
			title = t.Name
		}
	}
	return s.OpenConversation(ctx, &api.Conversation{
		Metadata: api.ObjectMeta{GenerateName: "agent-" + short + "-"},
		Spec: api.ConversationSpec{Channel: channel, Title: title,
			Agent: &api.AgentRef{Sink: sinkKind, Address: short}},
	})
}

func shortSession(session string) string {
	session = strings.TrimSpace(session)
	if len(session) > 8 && strings.Count(session, "-") >= 4 {
		return session[:8]
	}
	return session
}

// sinkOf is the delivery sink of the session's conversation, or the default.
func (s *Service) sinkOf(short string) string {
	items, _, err := s.conversations.List()
	if err != nil {
		return sessionSink
	}
	for i := range items {
		if a := items[i].Spec.Agent; a != nil && a.Address == short && !items[i].Spec.Closed {
			return a.Sink
		}
	}
	return sessionSink
}
