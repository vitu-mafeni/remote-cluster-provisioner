package aws

import (
	"context"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func badMFASecret() map[string]string {
	return map[string]string{
		"awsAccessKeyId":     "AKIAEXAMPLE",
		"awsSecretAccessKey": "s3cr3t-value",
		"mfaSerialNumber":    "arn:aws:iam::123456789012:mfa/u",
		"mfaTotpSecret":      "!!not-base32!!", // TOTP generation fails without any network call
	}
}

func streak(m *CredentialManager, k credKey) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if f := m.failures[k]; f != nil {
		return f.streak
	}
	return 0
}

// A failed refresh is reused during the backoff window (no new STS attempt),
// but editing the secret retries at once, and success clears the failure.
func TestFailedRefreshBacksOffUntilSecretChanges(t *testing.T) {
	secret := staticSecret(badMFASecret())
	c := fake.NewClientBuilder().WithObjects(secret).Build()
	m := NewCredentialManager(c, testLogger())
	k := credKey{"ns", "creds", "us-east-1"}
	ctx := context.Background()

	_, err1 := m.Get(ctx, "ns", "creds", "us-east-1")
	if err1 == nil {
		t.Fatal("expected failure for invalid TOTP seed")
	}
	_, err2 := m.Get(ctx, "ns", "creds", "us-east-1")
	if err2 != err1 || streak(m, k) != 1 {
		t.Fatalf("second Get should return the remembered error without retrying (streak=%d)", streak(m, k))
	}

	// Edit the secret (new resourceVersion) but keep it broken: retried at once.
	secret.Data["awsSecretAccessKey"] = []byte("rotated")
	if err := c.Update(ctx, secret); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Get(ctx, "ns", "creds", "us-east-1"); err == nil || streak(m, k) != 2 {
		t.Fatalf("edited secret should be retried immediately (streak=%d, err=%v)", streak(m, k), err)
	}

	// Fix it (static keys only): succeeds and clears the failure.
	delete(secret.Data, "mfaSerialNumber")
	delete(secret.Data, "mfaTotpSecret")
	if err := c.Update(ctx, secret); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Get(ctx, "ns", "creds", "us-east-1"); err != nil {
		t.Fatalf("fixed secret should resolve: %v", err)
	}
	if streak(m, k) != 0 {
		t.Error("success must clear the failure record")
	}
}

// A caller waiting behind an in-flight refresh gives up when its ctx ends
// instead of blocking its worker.
func TestRefreshWaiterHonoursContext(t *testing.T) {
	m := NewCredentialManager(nil, testLogger())
	k := credKey{"ns", "creds", "us-east-1"}
	m.keyLock(k) <- struct{}{} // simulate a stuck refresh holding the key
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := m.refresh(ctx, k); err == nil {
		t.Fatal("expected ctx error")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("waiter did not give up promptly")
	}
}

func TestFailureBackoffIsBounded(t *testing.T) {
	if failureBackoff(1) != failureBackoffMin {
		t.Errorf("first backoff = %v", failureBackoff(1))
	}
	if failureBackoff(2) != 2*failureBackoffMin {
		t.Errorf("second backoff = %v", failureBackoff(2))
	}
	if failureBackoff(100) != failureBackoffMax {
		t.Errorf("backoff not capped: %v", failureBackoff(100))
	}
}
