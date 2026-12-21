package nats

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

// userCredentials is natsgo.UserCredentials with support for an ML-DSA user
// key. nats.go signs the server nonce without the context string that the
// server requires for ML-DSA, so the server refuses its signature. The file is
// read again on every connect.
func userCredentials(path string) natsgo.Option {
	return natsgo.UserJWT(
		func() (string, error) {
			raw, err := readCreds(path)
			if err != nil {
				return "", err
			}
			defer clear(raw)

			return nkeys.ParseDecoratedJWT(raw)
		},
		func(nonce []byte) ([]byte, error) {
			raw, err := readCreds(path)
			if err != nil {
				return nil, err
			}
			defer clear(raw)

			kp, err := nkeys.ParseDecoratedNKey(raw)
			if err != nil {
				return nil, fmt.Errorf("could not read the user key of creds file %s: %w", path, err)
			}
			defer kp.Wipe()

			if kp.Algorithm().IsPostQuantum() {
				return kp.SignWithContext(nonce, nkeys.ContextClientAuthNonceV1)
			}

			return kp.Sign(nonce)
		},
	)
}

// readCreds reads the creds file at path. Like nats.go, it expands environment
// variables and a leading "~" in path.
func readCreds(path string) ([]byte, error) {
	path = os.ExpandEnv(path)

	if rest, ok := strings.CutPrefix(path, "~"); ok {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("could not expand creds file path: %w", err)
		}

		path = filepath.Join(home, rest)
	}

	// #nosec G304 -- the operator sets the path
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("could not read creds file: %w", err)
	}

	return raw, nil
}
