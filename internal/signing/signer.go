package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sort"
)

type Key struct {
	ID     string
	Secret []byte
}

type Signer struct {
	keys []Key
}

func New(keys ...Key) (*Signer, error) {
	if len(keys) == 0 {
		return nil, errors.New("at least one signing key is required")
	}
	for _, key := range keys {
		if key.ID == "" || len(key.Secret) == 0 {
			return nil, errors.New("signing keys need an id and secret")
		}
	}
	copyKeys := append([]Key(nil), keys...)
	sort.Slice(copyKeys, func(i, j int) bool { return copyKeys[i].ID < copyKeys[j].ID })
	return &Signer{keys: copyKeys}, nil
}

func (s *Signer) Sign(message []byte) map[string]string {
	result := make(map[string]string, len(s.keys))
	for _, key := range s.keys {
		mac := hmac.New(sha256.New, key.Secret)
		_, _ = mac.Write(message)
		result[key.ID] = hex.EncodeToString(mac.Sum(nil))
	}
	return result
}

func (s *Signer) Header(message []byte) string {
	signatures := s.Sign(message)
	ids := make([]string, 0, len(signatures))
	for id := range signatures {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	result := ""
	for i, id := range ids {
		if i > 0 {
			result += ", "
		}
		result += id + "=" + signatures[id]
	}
	return result
}
