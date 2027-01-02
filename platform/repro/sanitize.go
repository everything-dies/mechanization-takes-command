package repro

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// Policy assigns data classes and controls sanitization.
type Policy struct {
	PseudonymizeClasses []string
	RedactClasses       []string
	FieldClasses        map[string]string
	SensitiveHeaders    []string
	MaxFreeTextBytes    int
}

func normalize(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '_' || r == '-' {
			return -1
		}
		return unicode.ToLower(r)
	}, s)
}
func containsClass(classes []string, class string) bool {
	for _, c := range classes {
		if strings.EqualFold(c, class) && class != "" {
			return true
		}
	}
	return false
}

var canonicalUUID = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// Sanitize returns a sanitized copy using a fresh, ephemeral salt.
func Sanitize(bundle Bundle, policy Policy) (Bundle, error) {
	var salt [32]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return Bundle{}, err
	}
	classes := make(map[string]string, len(policy.FieldClasses))
	for name, class := range policy.FieldClasses {
		key := normalize(name)
		if previous, ok := classes[key]; ok && !strings.EqualFold(previous, class) {
			return Bundle{}, fmt.Errorf("conflicting classes for field %q", name)
		}
		classes[key] = class
	}
	pseudonyms := make(map[string]string)
	pseudonymize := func(s string) string {
		mac := hmac.New(sha256.New, salt[:])
		_, _ = mac.Write([]byte(s))
		digest := hex.EncodeToString(mac.Sum(nil))
		var result string
		switch {
		case canonicalUUID.MatchString(s):
			b, _ := strconv.ParseUint(digest[16:17], 16, 8)
			result = fmt.Sprintf("%s-%s-4%s-%x%s-%s", digest[:8], digest[8:12], digest[13:16], (b&3)|8, digest[17:20], digest[20:32])
		case strings.Contains(s, "@"):
			result = "pseudo_" + digest[:12] + "@example.invalid"
		default:
			result = "pseudo_" + digest[:16]
		}
		pseudonyms[s] = result
		return result
	}
	const maxWalkDepth = 128
	var walk func(any, int) any
	walk = func(value any, depth int) any {
		if depth > maxWalkDepth {
			return "<redacted:depth>"
		}
		switch v := value.(type) {
		case map[string]any:
			result := make(map[string]any, len(v))
			for key, item := range v {
				class := classes[normalize(key)]
				switch {
				case containsClass(policy.RedactClasses, class):
					if s, ok := item.(string); ok {
						result[key] = fmt.Sprintf("<redacted:len=%d>", len(s))
					} else {
						result[key] = "<redacted>"
					}
				case containsClass(policy.PseudonymizeClasses, class):
					if s, ok := item.(string); ok {
						result[key] = pseudonymize(s)
					} else {
						result[key] = "<redacted>"
					}
				default:
					result[key] = walk(item, depth+1)
				}
			}
			return result
		case []any:
			result := make([]any, len(v))
			for i, item := range v {
				result[i] = walk(item, depth+1)
			}
			return result
		case string:
			if policy.MaxFreeTextBytes > 0 && len(v) > policy.MaxFreeTextBytes {
				return fmt.Sprintf("<redacted:len=%d>", len(v))
			}
		}
		return value
	}
	cleanJSON := func(raw json.RawMessage) (json.RawMessage, error) {
		if len(raw) == 0 {
			return nil, nil
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var value any
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		if !json.Valid(raw) {
			return nil, errors.New("invalid JSON")
		}
		return json.Marshal(walk(value, 0))
	}
	var err error
	if bundle.Request.Body, err = cleanJSON(bundle.Request.Body); err != nil {
		return Bundle{}, fmt.Errorf("request body: %w", err)
	}
	if bundle.Response.Body, err = cleanJSON(bundle.Response.Body); err != nil {
		return Bundle{}, fmt.Errorf("response body: %w", err)
	}
	bundle.ServiceCalls = append([]ServiceCall(nil), bundle.ServiceCalls...)
	for i := range bundle.ServiceCalls {
		if bundle.ServiceCalls[i].Request, err = cleanJSON(bundle.ServiceCalls[i].Request); err != nil {
			return Bundle{}, fmt.Errorf("service request: %w", err)
		}
		if bundle.ServiceCalls[i].Response, err = cleanJSON(bundle.ServiceCalls[i].Response); err != nil {
			return Bundle{}, fmt.Errorf("service response: %w", err)
		}
	}
	if bundle.FlowState, err = cleanJSON(bundle.FlowState); err != nil {
		return Bundle{}, fmt.Errorf("flow state: %w", err)
	}
	if bundle.Tables != nil {
		raw, marshalErr := json.Marshal(bundle.Tables)
		if marshalErr != nil {
			return Bundle{}, fmt.Errorf("tables: %w", marshalErr)
		}
		raw, err = cleanJSON(raw)
		if err != nil {
			return Bundle{}, fmt.Errorf("tables: %w", err)
		}
		bundle.Tables = nil
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err = decoder.Decode(&bundle.Tables); err != nil {
			return Bundle{}, err
		}
	}
	strip := func(headers map[string]string) map[string]string {
		if headers == nil {
			return nil
		}
		result := make(map[string]string, len(headers))
		for k, v := range headers {
			sensitive := false
			for _, h := range append([]string{"Authorization", "Cookie", "Set-Cookie", "X-Api-Key", "Proxy-Authorization"}, policy.SensitiveHeaders...) {
				if strings.EqualFold(k, h) {
					sensitive = true
					break
				}
			}
			if !sensitive {
				result[k] = v
			}
		}
		return result
	}
	bundle.Request.Headers = strip(bundle.Request.Headers)
	bundle.Response.Headers = strip(bundle.Response.Headers)
	if bundle.Query != nil {
		cleanQuery := make(map[string]string, len(bundle.Query))
		for k, v := range bundle.Query {
			class := classes[normalize(k)]
			switch {
			case containsClass(policy.RedactClasses, class):
				cleanQuery[k] = fmt.Sprintf("<redacted:len=%d>", len(v))
			case containsClass(policy.PseudonymizeClasses, class):
				cleanQuery[k] = pseudonymize(v)
			default:
				cleanQuery[k] = v
			}
		}
		bundle.Query = cleanQuery
	}
	if len(pseudonyms) > 0 {
		type pair struct{ k, v string }
		pairs := make([]pair, 0, len(pseudonyms))
		for k, v := range pseudonyms {
			if k == "" {
				continue
			}
			pairs = append(pairs, pair{k, v})
		}
		slices.SortFunc(pairs, func(a, b pair) int {
			if len(a.k) != len(b.k) {
				if len(a.k) > len(b.k) {
					return -1
				}
				return 1
			}
			return strings.Compare(a.k, b.k)
		})
		replacerArgs := make([]string, 0, len(pairs)*2)
		for _, p := range pairs {
			replacerArgs = append(replacerArgs, p.k, p.v)
		}
		replacer := strings.NewReplacer(replacerArgs...)
		replaceRaw := func(raw json.RawMessage) json.RawMessage {
			if len(raw) == 0 {
				return raw
			}
			return []byte(replacer.Replace(string(raw)))
		}

		bundle.Path = replacer.Replace(bundle.Path)
		if bundle.Query != nil {
			for k, v := range bundle.Query {
				bundle.Query[k] = replacer.Replace(v)
			}
		}
		bundle.Request.Body = replaceRaw(bundle.Request.Body)
		bundle.Response.Body = replaceRaw(bundle.Response.Body)
		for i := range bundle.ServiceCalls {
			bundle.ServiceCalls[i].Request = replaceRaw(bundle.ServiceCalls[i].Request)
			bundle.ServiceCalls[i].Response = replaceRaw(bundle.ServiceCalls[i].Response)
		}
		bundle.FlowState = replaceRaw(bundle.FlowState)
	}
	bundle.Sanitized = true
	bundle.SanitizerVersion = "v1"
	return bundle, nil
}
