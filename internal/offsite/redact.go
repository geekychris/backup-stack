package offsite

import (
	"regexp"
	"strings"
)

// MaxMessageLen bounds one message after redaction.
const MaxMessageLen = 600

var pemRE = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`)

// Redact replaces every secret (and PEM private key block) in msg with
// "***" and truncates it. Empty secrets are ignored; longer secrets are
// replaced first so a secret that contains another is hidden whole.
func Redact(msg string, secrets []string) string {
	msg = pemRE.ReplaceAllString(msg, "***")
	ss := make([]string, 0, len(secrets))
	for _, s := range secrets {
		if s = strings.TrimSpace(s); len(s) >= 4 {
			ss = append(ss, s)
		}
	}
	for i := 1; i < len(ss); i++ { // insertion sort, longest first
		for j := i; j > 0 && len(ss[j]) > len(ss[j-1]); j-- {
			ss[j], ss[j-1] = ss[j-1], ss[j]
		}
	}
	for _, s := range ss {
		msg = strings.ReplaceAll(msg, s, "***")
	}
	if len(msg) > MaxMessageLen {
		msg = msg[:MaxMessageLen] + "…"
	}
	return msg
}
