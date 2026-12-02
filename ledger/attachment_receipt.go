package ledger

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strconv"
)

type PriorAttachment struct {
	Node        string `json:"node,omitempty"`
	Epoch       uint64 `json:"epoch,omitempty"`
	TokenDigest string `json:"tokenDigest,omitempty"`
}

type AttachmentChange struct {
	Volume   string          `json:"volume"`
	Key      string          `json:"key"`
	Action   AttachAction    `json:"action"`
	Node     string          `json:"node"`
	Epoch    uint64          `json:"epoch"`
	Previous PriorAttachment `json:"previous"`
	Revision uint64          `json:"revision"`
}

func (p PriorAttachment) Matches(node string, epoch uint64, token string) bool {
	if node == "" || token == "" || p.Node != node || p.Epoch != epoch {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(p.TokenDigest), []byte(digest(token))) == 1
}

func digest(token string) string {
	const prefix = "volumekite-attachment-v1:"
	sum := sha256.Sum256([]byte(prefix + token))
	return hex.EncodeToString(sum[:])
}

func (s *State) PublishAttachmentChange(intent AttachIntent, receipt DeviceReceipt) error {
	if intent.Key != receipt.Key || intent.Volume != receipt.Device || string(intent.Action) != receipt.Action ||
		intent.Target.Node != receipt.Node || intent.Target.Epoch != receipt.Epoch {
		return fmt.Errorf("%w: attachment receipt disagrees with its intent", ErrConflict)
	}
	if _, exists := s.AttachmentChanges[intent.Key]; exists {
		return fmt.Errorf("%w: attachment change %q already published", ErrConflict, intent.Key)
	}
	var previous PriorAttachment
	if a := intent.Previous; !a.Empty() {
		previous = PriorAttachment{Node: a.Node, Epoch: a.Epoch, TokenDigest: digest(a.Token)}
	}
	s.AttachmentChanges[intent.Key] = AttachmentChange{
		Volume:   intent.Volume,
		Key:      intent.Key,
		Action:   intent.Action,
		Node:     intent.Target.Node,
		Epoch:    intent.Target.Epoch,
		Previous: previous,
		Revision: s.Revision,
	}
	return nil
}

func (s *State) validateAttachmentChanges() error {
	for key, change := range s.AttachmentChanges {
		r := s.DeviceReceipts[key]
		v := s.Volumes[change.Volume]
		if v.ID == "" || key != change.Key || r.Action != string(change.Action) ||
			r.Device != v.Device || r.Node != change.Node || r.Epoch != change.Epoch ||
			change.Revision == 0 || change.Revision > s.Revision || change.Epoch > s.Epochs[change.Volume] {
			return invalid("bad attachment change receipt %q", key)
		}
		connectKey := attachmentKey(change.Volume, change.Epoch)
		switch change.Action {
		case Connect:
			if key != connectKey || change.Previous.Epoch >= change.Epoch {
				return invalid("attachment change %q has invalid connect order", key)
			}
		case AttachShared:
			if key != connectKey || change.Previous.Epoch >= change.Epoch {
				return invalid("attachment change %q has invalid shared connect order", key)
			}
		case Disconnect:
			if key != "detach-"+connectKey ||
				change.Previous.Epoch != change.Epoch || change.Previous.Node != change.Node {
				return invalid("attachment change %q has invalid detach order", key)
			}
		case DetachShared:
			if key != "detach-"+connectKey ||
				change.Previous.Epoch != change.Epoch || change.Previous.Node != change.Node {
				return invalid("attachment change %q has invalid shared detach order", key)
			}
		default:
			return invalid("unknown attachment change %q", key)
		}
		if err := s.validatePriorChange(change); err != nil {
			return err
		}
	}
	for key, a := range s.SharedAttachments {
		if existing := s.AttachmentChanges[key]; existing.Volume != a.Volume || existing.Action != AttachShared ||
			existing.Epoch != a.Epoch || existing.Node != a.Node {
			return invalid("shared attachment %q has no matching change", key)
		}
	}
	for id, a := range s.Attachments {
		if existing := s.AttachmentChanges[a.AttachKey]; existing.Volume != id || existing.Action != Connect ||
			existing.Epoch != a.Epoch || existing.Node != a.Node {
			return invalid("active attachment %q has no matching change", id)
		}
	}
	return nil
}

func (s *State) PublishAttachmentResult(intent AttachIntent) error {
	switch intent.Action {
	case Connect:
		if _, ok := s.SharedAttachments[intent.Target.AttachKey]; ok {
			return fmt.Errorf("%w: shared reader collided with exclusive attach", ErrConflict)
		}
		// The exclusive attach evicts any readers on a shared-read volume.
		for key, a := range s.SharedAttachments {
			if a.Volume == intent.Volume {
				delete(s.SharedAttachments, key)
			}
		}
		s.Attachments[intent.Volume] = intent.Target
	case AttachShared:
		if _, ok := s.Attachments[intent.Volume]; ok {
			return fmt.Errorf("%w: shared attach on exclusive volume", ErrConflict)
		}
		s.SharedAttachments[intent.Target.AttachKey] = intent.Target
	case Disconnect:
		delete(s.Attachments, intent.Volume)
	case DetachShared:
		delete(s.SharedAttachments, intent.Previous.AttachKey)
	default:
		return fmt.Errorf("%w: unrecognized attach intent", ErrInvalid)
	}
	return nil
}

func attachmentKey(volume string, epoch uint64) string {
	return "attach-" + volume + "-" + strconv.FormatUint(epoch, 10)
}

func (s *State) validatePriorChange(change AttachmentChange) error {
	p := change.Previous
	if p == (PriorAttachment{}) {
		return nil
	}
	raw, err := hex.DecodeString(p.TokenDigest)
	old := s.AttachmentChanges[attachmentKey(change.Volume, p.Epoch)]
	if err != nil || len(raw) != sha256.Size || p.Epoch == 0 ||
		(old.Action != Connect && old.Action != AttachShared) ||
		old.Node != p.Node || old.Revision >= change.Revision {
		return invalid("attachment change %q has invalid prior identity", change.Key)
	}
	return nil
}
