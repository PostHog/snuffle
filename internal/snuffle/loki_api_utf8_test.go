package snuffle

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestParseLokiProtoEntryReplacesInvalidUTF8(t *testing.T) {
	line := "caf\xe9 Paris timeout"
	data := append([]byte{0x12, byte(len(line))}, line...)
	entry, err := parseLokiProtoEntry(data)
	if err != nil {
		t.Fatal(err)
	}
	if !utf8.ValidString(entry.line) {
		t.Fatalf("line is not valid UTF-8: %q", entry.line)
	}
	if !strings.Contains(entry.line, "Paris timeout") {
		t.Fatalf("line lost its text: %q", entry.line)
	}
}
