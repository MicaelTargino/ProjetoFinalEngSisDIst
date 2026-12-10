package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const secret = "test-secret-0123456789abcdef-0123456789"

func TestIssueAndVerify(t *testing.T) {
	s, _ := NewSigner(secret, time.Minute)
	tok, err := s.Issue("alice", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	user, err := s.Verify(tok)
	if err != nil || user != "alice" {
		t.Fatalf("user=%q err=%v", user, err)
	}
}

func TestRejectsExpiredWrongSecretAndAlgNone(t *testing.T) {
	s, _ := NewSigner(secret, time.Minute)
	other, _ := NewSigner(secret+"x", time.Minute)

	expired, _ := s.Issue("alice", time.Now().Add(-2*time.Minute))
	forged, _ := other.Issue("alice", time.Now())
	none, _ := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{
		Issuer: Issuer, Subject: "alice", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	wrongIss, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Issuer: "outro", Subject: "alice", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}).SignedString([]byte(secret))

	for name, tok := range map[string]string{"expirado": expired, "outro segredo": forged, "alg none": none, "emissor errado": wrongIss} {
		if _, err := s.Verify(tok); err == nil {
			t.Errorf("%s: token aceito", name)
		}
	}
}

func TestShortSecretIsRefused(t *testing.T) {
	if _, err := NewSigner("curto", time.Minute); err == nil {
		t.Fatal("segredo curto aceito")
	}
}

func TestRequireMiddleware(t *testing.T) {
	s, _ := NewSigner(secret, time.Minute)
	tok, _ := s.Issue("bob", time.Now())
	h := s.Require(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(User(r.Context()))) })

	cases := map[string]int{"": 401, "Bearer lixo": 401, "Bearer " + tok: 200}
	for header, want := range cases {
		r := httptest.NewRequest("GET", "/", nil)
		if header != "" {
			r.Header.Set("Authorization", header)
		}
		w := httptest.NewRecorder()
		h(w, r)
		if w.Code != want {
			t.Errorf("header %q: código %d, esperado %d", header, w.Code, want)
		}
		if want == 200 && w.Body.String() != "bob" {
			t.Errorf("usuário %q", w.Body.String())
		}
	}
}
