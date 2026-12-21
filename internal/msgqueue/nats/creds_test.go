package nats

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/nats-io/nkeys"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCredsFileSignsNonce checks the signature of the server nonce as the NATS
// server does: with a context string for an ML-DSA user key, without one for an
// Ed25519 user key.
func TestCredsFileSignsNonce(t *testing.T) {
	for _, alg := range nkeys.SignatureAlgorithms() {
		t.Run(alg.String(), func(t *testing.T) {
			user, err := nkeys.CreatePairWithAlg(nkeys.PrefixByteUser, alg)
			require.NoError(t, err)

			seed, err := user.Seed()
			require.NoError(t, err)

			path := filepath.Join(t.TempDir(), "nats.creds")
			creds := fmt.Sprintf("-----BEGIN NATS USER JWT-----\neyJ0eXAiOiJKV1QifQ.e30.sig\n------END NATS USER JWT------\n\n"+
				"-----BEGIN USER NKEY SEED-----\n%s\n------END USER NKEY SEED------\n", seed)
			require.NoError(t, os.WriteFile(path, []byte(creds), 0o600))

			o, err := applyConnectOptions(t, "tls://nats:4222", ConnConfig{CredsFile: path})
			require.NoError(t, err)

			token, err := o.UserJWT()
			require.NoError(t, err)
			assert.Equal(t, "eyJ0eXAiOiJKV1QifQ.e30.sig", token)

			nonce := []byte("server-nonce")
			sig, err := o.SignatureCB(nonce)
			require.NoError(t, err)

			if alg.IsPostQuantum() {
				assert.NoError(t, user.VerifyWithContext(nonce, sig, nkeys.ContextClientAuthNonceV1))
			} else {
				assert.NoError(t, user.Verify(nonce, sig))
			}
		})
	}
}
