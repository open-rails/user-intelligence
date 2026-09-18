package intelligence

import (
	"context"
	"fmt"

	"github.com/open-rails/contentkit/content"
	"github.com/open-rails/contentkit/contentref"
	"github.com/open-rails/contentkit/search"

	"github.com/open-rails/user-intelligence/classify"
	"github.com/open-rails/user-intelligence/embed"
	"github.com/open-rails/user-intelligence/moderate"
	"github.com/open-rails/user-intelligence/privacy"
)

// The ports this library implements. ContentKit stays deterministic and never
// imports this module; the host registers these on its ContentKit runtime.
var (
	_ search.DocumentSink       = (*documentSink)(nil)
	_ content.ContentModerator  = (*contentModerator)(nil)
	_ content.AnswerClassifier  = (*answerClassifier)(nil)
	_ content.PrivateDataEraser = (*privacy.Eraser)(nil)
)

// DocumentSink is ContentKit's document port: every published keyword document
// is delivered here and becomes a semantic document. Returns nil when
// embedding is not configured, which ContentKit reads as "no sink".
func (r *Runtime) DocumentSink() search.DocumentSink {
	if r.index == nil {
		return nil
	}
	return &documentSink{idx: r.index}
}

// ContentModerator is ContentKit's screening port. Returns nil when moderation
// is not configured, which ContentKit reads as "publish everything".
func (r *Runtime) ContentModerator() content.ContentModerator {
	if r.moderator == nil {
		return nil
	}
	return &contentModerator{m: r.moderator, namespaces: r.namespaces}
}

// AnswerClassifier is ContentKit's free-text poll port. Returns nil when
// grouping is not configured, which makes ContentKit refuse free-text polls.
func (r *Runtime) AnswerClassifier() content.AnswerClassifier {
	if r.classifier == nil {
		return nil
	}
	return &answerClassifier{c: r.classifier, tenant: r.tenant}
}

type documentSink struct{ idx *embed.Index }

func (s *documentSink) Upsert(ctx context.Context, doc search.PublishedDocument) error {
	return s.idx.Put(ctx, embed.Document{
		Key:      documentKey(doc.DocumentKey),
		Version:  doc.Version,
		Title:    doc.Title,
		Aliases:  doc.Aliases,
		Keywords: doc.Keywords,
	})
}

func (s *documentSink) Delete(ctx context.Context, key search.DocumentKey, version int64) error {
	return s.idx.Delete(ctx, documentKey(key), version)
}

func documentKey(k search.DocumentKey) embed.Key {
	return embed.Key{Ref: contentRef(k.ContentRef), Language: k.Language}
}

func contentRef(r contentref.ContentRef) embed.Ref {
	return embed.Ref{
		TenantID:         r.TenantID,
		ContentKind:      r.ContentKind,
		ContentID:        r.ContentID,
		ContentVersionID: r.Version(),
	}
}

type contentModerator struct {
	m          *moderate.Moderator
	namespaces map[string]string
}

// Screen maps ContentKit's write to a policy namespace and back. Comments and
// posts share the comments policy unless the host maps them apart.
func (a *contentModerator) Screen(ctx context.Context, in content.ModerationInput) (content.Verdict, error) {
	namespace := moderate.NamespaceComments
	if mapped, ok := a.namespaces[in.Kind]; ok && mapped != "" {
		namespace = mapped
	}
	v, err := a.m.Screen(ctx, moderate.Input{
		Namespace:   namespace,
		SubjectType: in.Ref.ContentKind,
		SubjectID:   in.Ref.ContentID,
		ItemID:      in.ItemID,
		Actor:       in.SubjectID,
		Title:       in.Title,
		Text:        in.Text,
	})
	if err != nil {
		return content.Verdict{}, err
	}
	return content.Verdict{
		Decision:      content.Decision(v.Decision),
		Reason:        v.Reason,
		Model:         v.Model,
		PromptVersion: v.PromptVersion,
		Confidence:    v.Confidence,
	}, nil
}

type answerClassifier struct {
	c      *classify.Classifier
	tenant string
}

// Classify groups one free-text poll answer. ContentKit owns the answer rows
// and the counts it publishes; this returns only the group.
func (a *answerClassifier) Classify(ctx context.Context, an content.Answer) (content.GroupAssignment, error) {
	if an.Tenant != "" && an.Tenant != a.tenant {
		return content.GroupAssignment{}, fmt.Errorf("intelligence: answer of tenant %q on a runtime bound to %q", an.Tenant, a.tenant)
	}
	got, err := a.c.Classify(ctx, classify.Item{
		Namespace: an.QuestionID,
		ItemID:    an.AnswerID,
		SubjectID: an.SubjectID,
		Text:      an.Text,
		Revision:  an.Revision,
	})
	if err != nil {
		return content.GroupAssignment{}, err
	}
	return content.GroupAssignment{GroupID: got.GroupID, Label: got.Label}, nil
}
