package moderate

import "fmt"

// Namespaces are the policy buckets. A host may register more.
const (
	NamespaceComments     = "comments"
	NamespaceDescriptions = "descriptions"
	NamespaceReports      = "reports"
)

// Policy is one namespace's screening rules. The thresholds exist because the
// owner's rule is that auto-reject is rare: a model reject below RejectAt, or
// without a reason, becomes a review instead.
type Policy struct {
	Namespace string
	// Prompt is the registered prompt id (see the prompt package).
	Prompt string
	// AllowReject lets a model verdict reject on its own. False sends every
	// reject to a human.
	AllowReject bool
	// RequireHuman holds everything for review whatever the model answers.
	// Set it wherever the effect of an approval is not reversible by the
	// author — a description edit rewrites public content.
	RequireHuman bool
	// RejectAt / ApproveAt are the confidence floors for acting without a
	// human. Anything below either floor is a review.
	RejectAt  float64
	ApproveAt float64
	// FewShot is how many recent human decisions are shown to the model. 0
	// disables few-shot.
	FewShot int
	// MaxRunes bounds what is sent to the provider.
	MaxRunes int
	// Theme asks the model for a theme slug (reports only).
	Theme bool
}

// DefaultPolicies are the owner's defaults: comments may auto-reject the
// obvious cases, descriptions never auto-apply or auto-reject, and a report is
// never rejected at all — it is feedback, and it goes to the operator queue.
func DefaultPolicies() []Policy {
	return []Policy{
		{
			Namespace: NamespaceComments, Prompt: "moderate.comments",
			AllowReject: true, RejectAt: 0.9, ApproveAt: 0.6, FewShot: 8, MaxRunes: 4000,
		},
		{
			Namespace: NamespaceDescriptions, Prompt: "moderate.descriptions",
			AllowReject: false, RequireHuman: true, RejectAt: 1, ApproveAt: 1, FewShot: 8, MaxRunes: 8000,
		},
		{
			Namespace: NamespaceReports, Prompt: "moderate.reports",
			AllowReject: false, RequireHuman: true, RejectAt: 1, ApproveAt: 1, FewShot: 0, MaxRunes: 4000, Theme: true,
		},
	}
}

func (p Policy) validate() error {
	switch {
	case p.Namespace == "":
		return fmt.Errorf("moderate: policy needs a namespace")
	case p.Prompt == "":
		return fmt.Errorf("moderate: policy %q needs a prompt", p.Namespace)
	case p.RejectAt < 0 || p.RejectAt > 1 || p.ApproveAt < 0 || p.ApproveAt > 1:
		return fmt.Errorf("moderate: policy %q thresholds must be within [0,1]", p.Namespace)
	}
	return nil
}

func (p Policy) maxRunes() int {
	if p.MaxRunes > 0 {
		return p.MaxRunes
	}
	return 4000
}

// decide turns a model answer into the stored decision. Everything uncertain
// lands on review, which is the only safe default: it keeps the text, shows
// the author why, and puts a human in front of it.
func (p Policy) decide(raw Decision, reason string, confidence float64) (Decision, string) {
	if p.RequireHuman {
		if reason == "" {
			reason = ReasonUnsure
		}
		return DecisionReview, reason
	}
	switch raw {
	case DecisionApprove:
		if confidence >= p.ApproveAt {
			return DecisionApprove, ""
		}
		return DecisionReview, ReasonUnsure
	case DecisionReject:
		if p.AllowReject && confidence >= p.RejectAt && reason != "" {
			return DecisionReject, reason
		}
		if reason == "" {
			reason = ReasonUnsure
		}
		return DecisionReview, reason
	default:
		if reason == "" {
			reason = ReasonUnsure
		}
		return DecisionReview, reason
	}
}
