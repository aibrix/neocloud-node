package runpod

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const testAuthorizedKey = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAILXGDN/SclOozk1xsDztpmhGiKkkrfQB9SKoO8dSIQQZ me@example.com"

func TestEnsureSSHKeyRegisteredAlreadyPresent(t *testing.T) {
	puts := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			puts++
		}
		fmt.Fprintf(w, `{"keys":[%q]}`, testAuthorizedKey)
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL})
	registered, err := c.EnsureSSHKeyRegistered(context.Background(), testAuthorizedKey+" different-comment")
	if err != nil {
		t.Fatal(err)
	}
	if registered || puts != 0 {
		t.Fatalf("registered=%v puts=%d", registered, puts)
	}
}

func TestEnsureSSHKeyRegisteredMergesInsteadOfReplacing(t *testing.T) {
	const otherKey = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOtherKeyMaterialHere0123456789abcdefghijkl other@example.com"
	var put sshKeysResponse
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			fmt.Fprintf(w, `{"keys":[%q]}`, otherKey)
		case http.MethodPut:
			if err := json.NewDecoder(r.Body).Decode(&put); err != nil {
				t.Errorf("decode: %v", err)
			}
			fmt.Fprintf(w, `{"keys":[%q,%q]}`, otherKey, testAuthorizedKey)
		}
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL})
	registered, err := c.EnsureSSHKeyRegistered(context.Background(), testAuthorizedKey)
	if err != nil {
		t.Fatal(err)
	}
	if !registered {
		t.Fatal("expected registration")
	}
	if len(put.Keys) != 2 || put.Keys[0] != otherKey || put.Keys[1] != testAuthorizedKey {
		t.Fatalf("PUT keys=%v", put.Keys)
	}
}

func TestEnsureSSHKeyRegisteredRejectsInvalidKey(t *testing.T) {
	c := NewClient(Config{BaseURL: "http://127.0.0.1:1"})
	if _, err := c.EnsureSSHKeyRegistered(context.Background(), "not-a-key"); err == nil || !strings.Contains(err.Error(), "invalid SSH public key") {
		t.Fatalf("error=%v", err)
	}
}

func TestEnsureSSHKeyRegisteredSurfacesForbidden(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer s.Close()
	c := NewClient(Config{BaseURL: s.URL})
	if _, err := c.EnsureSSHKeyRegistered(context.Background(), testAuthorizedKey); err == nil {
		t.Fatal("expected error")
	}
}
