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
	striped := len(s.Volumes[intent.Volume].Stripes) != 0
	deviceOK := intent.Volume == receipt.Device
	if striped {
		deviceOK = receipt.Device == s.Volumes[intent.Volume].Stripes[0].Device
	}
	if intent.Key != receipt.Key || !deviceOK || string(intent.Action) != receipt.Action ||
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
		plainDevice := r.Device
		if len(v.Stripes) != 0 {
			plainDevice = v.Stripes[0].Device
		}
		if v.ID == "" || key != change.Key || r.Action != string(change.Action) ||
			r.Device != plainDevice || r.Node != change.Node || r.Epoch != change.Epoch ||
			change.Revision == 0 || change.Revision > s.Revision || change.Epoch > s.Epochs[change.Volume] {
			return invalid("bad attachment change receipt %q", key)
		}
		connectKey := attachmentKey(change.Volume, change.Epoch)
		switch change.Action {
		case Connect:
			if (len(v.Stripes) == 0 && key != connectKey) || (len(v.Stripes) != 0 && !isChildKey(v, key, change.Epoch, "attach-")) ||
				change.Previous.Epoch >= change.Epoch {
				return invalid("attachment change %q has invalid connect order", key)
			}
		case Disconnect:
			if (len(v.Stripes) == 0 && key != "detach-"+connectKey) || (len(v.Stripes) != 0 && !isChildKey(v, key, change.Epoch, "detach-attach-")) ||
				change.Previous.Epoch != change.Epoch || change.Previous.Node != change.Node {
				return invalid("attachment change %q has invalid detach order", key)
			}
		default:
			return invalid("unknown attachment change %q", key)
		}
		if err := s.validatePriorChange(change); err != nil {
			return err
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

// isChildKey reports whether key names the first child device of a striped
// volume at the given epoch with the given detach prefix.
func isChildKey(v Volume, key string, epoch uint64, prefix string) bool {
	if len(v.Stripes) == 0 {
		return false
	}
	want := prefix + v.Stripes[0].Device + "-" + strconv.FormatUint(epoch, 10)
	return key == want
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
	volume := s.Volumes[change.Volume]
	oldKey := attachmentKey(change.Volume, p.Epoch)
	if len(volume.Stripes) != 0 {
		oldKey = ChildAttachKey(volume.Stripes[0].Device, p.Epoch)
	}
	old := s.AttachmentChanges[oldKey]
	if err != nil || len(raw) != sha256.Size || p.Epoch == 0 || old.Action != Connect ||
		old.Node != p.Node || old.Revision >= change.Revision {
		return invalid("attachment change %q has invalid prior identity", change.Key)
	}
	return nil
}
