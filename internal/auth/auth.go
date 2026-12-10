// Package auth emite e valida os tokens JWT (HS256).
//
// O Kong valida o token na borda, e o order-service valida de novo antes de
// mexer em saldo (Zero Trust: estar dentro da rede não dá acesso a nada).
package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Issuer precisa ser igual à "key" do consumidor no deploy/kong/kong.yml.
const Issuer = "exchange-auth"

var ErrToken = errors.New("token inválido")

type Signer struct {
	secret []byte
	ttl    time.Duration
}

func NewSigner(secret string, ttl time.Duration) (*Signer, error) {
	if len(secret) < 32 {
		return nil, errors.New("JWT_SECRET precisa ter pelo menos 32 caracteres")
	}
	return &Signer{secret: []byte(secret), ttl: ttl}, nil
}

// Issue gera um token para o usuário.
func (s *Signer) Issue(userID string, now time.Time) (string, error) {
	claims := jwt.RegisteredClaims{
		Issuer:    Issuer,
		Subject:   userID,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(s.ttl)),
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(s.secret)
}

// Verify confere assinatura, algoritmo, emissor e validade, e devolve o usuário.
func (s *Signer) Verify(token string) (string, error) {
	var claims jwt.RegisteredClaims
	_, err := jwt.ParseWithClaims(token, &claims, func(*jwt.Token) (any, error) { return s.secret, nil },
		jwt.WithValidMethods([]string{"HS256"}),
		jwt.WithIssuer(Issuer),
		jwt.WithExpirationRequired(),
	)
	if err != nil || claims.Subject == "" {
		return "", ErrToken
	}
	return claims.Subject, nil
}

type ctxKey struct{}

// Require é o middleware que exige um Bearer token válido.
func (s *Signer) Require(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		h := r.Header.Get("Authorization")
		token, ok := strings.CutPrefix(h, "Bearer ")
		if !ok {
			http.Error(w, `{"error":"token ausente"}`, http.StatusUnauthorized)
			return
		}
		user, err := s.Verify(token)
		if err != nil {
			http.Error(w, `{"error":"token inválido"}`, http.StatusUnauthorized)
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, user)))
	}
}

// User devolve o usuário autenticado pelo middleware.
func User(ctx context.Context) string {
	u, _ := ctx.Value(ctxKey{}).(string)
	return u
}
