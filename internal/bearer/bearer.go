// Package bearer guards an HTTP handler with a shared bearer token.
package bearer

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
)

// Require wraps next so that only requests carrying "Authorization: Bearer
// <token>" reach it. Every other request gets 401 and a JSON error body. The
// comparison takes the same time for every wrong token of the same length.
func Require(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("WWW-Authenticate", `Bearer realm="corescope"`)
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "missing or wrong bearer token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}
