package keys

import (
	"bytes"
	"testing"

	"pbftbank/internal/msg"
)

func TestDeterministicKeys(t *testing.T) {
	a := Public("n1")
	b := Public("n1")
	if !bytes.Equal(a, b) {
		t.Fatal("the key derivation is not deterministic")
	}
	if bytes.Equal(Public("n1"), Public("n2")) {
		t.Fatal("two identities produced the same key")
	}
}

func TestSignVerify(t *testing.T) {
	r := &msg.Request{Client: "A", Type: msg.OpTransfer, Sender: "A", Receiver: "B", Amount: 3, Timestamp: 1}
	r.Sig = Sign(r)
	if !Verify(r, r.Sig) {
		t.Fatal("a correctly signed request did not verify")
	}
	if Verify(r, Corrupt(r.Sig)) {
		t.Fatal("a corrupted signature verified")
	}
	if Verify(r, nil) {
		t.Fatal("an empty signature verified")
	}
	// Any change to the body must invalidate the signature.
	r.Amount = 4
	if Verify(r, r.Sig) {
		t.Fatal("the signature survived a change to the amount")
	}
}

func TestSignatureIsBoundToTheSigner(t *testing.T) {
	pr := &msg.Prepare{View: 1, Seq: 1, Digest: "d", From: "n3"}
	// Signing with n4's key must not verify, because Verify uses the key of
	// the identity named inside the message.
	pr.Sig = SignAs("n4", pr)
	if Verify(pr, pr.Sig) {
		t.Fatal("a prepare signed by the wrong replica verified")
	}
	pr.Sig = SignAs("n3", pr)
	if !Verify(pr, pr.Sig) {
		t.Fatal("a correctly signed prepare did not verify")
	}
}

func TestVerifyRequiresRegisteredIdentity(t *testing.T) {
	for _, id := range []string{"", "n0", "n8", "n01", "unknown", "Z"} {
		t.Run("unregistered_"+id, func(t *testing.T) {
			// Signing derives and caches this identity's key. That must not
			// enroll it as a participant in the configured system.
			r := &msg.Request{Client: id, Type: msg.OpTransfer, Sender: "A", Receiver: "B", Amount: 1, Timestamp: 1}
			r.Sig = Sign(r)
			if Verify(r, r.Sig) {
				t.Fatal("an unregistered signing identity verified")
			}
		})
	}
	for _, id := range append(msg.NodeIDs(), msg.ClientIDs()...) {
		t.Run("registered_"+id, func(t *testing.T) {
			r := &msg.Request{Client: id, Type: msg.OpTransfer, Sender: "A", Receiver: "B", Amount: 1, Timestamp: 1}
			r.Sig = Sign(r)
			if !Verify(r, r.Sig) {
				t.Fatal("a registered signing identity was rejected")
			}
		})
	}
}

func TestCanonicalEncodingIsUnambiguous(t *testing.T) {
	a := &msg.Request{Client: "A", Sender: "AB", Receiver: "C"}
	b := &msg.Request{Client: "A", Sender: "A", Receiver: "BC"}
	if bytes.Equal(a.SignBytes(), b.SignBytes()) {
		t.Fatal("field boundaries are not encoded")
	}
	if a.Digest() == b.Digest() {
		t.Fatal("distinct requests share a digest")
	}
}
