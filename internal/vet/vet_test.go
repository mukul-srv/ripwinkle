package vet

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func TestCheck(t *testing.T) {
	problems, err := Check(t.Context(), ".", "./testdata/flows")
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile("testdata/flows/flows.go")
	if err != nil {
		t.Fatal(err)
	}
	want := regexp.MustCompile(`// want "(.+)"`)
	for i, line := range strings.Split(string(src), "\n") {
		var got []string
		for _, p := range problems {
			if p.Pos.Line == i+1 {
				got = append(got, p.Message)
			}
		}
		m := want.FindStringSubmatch(line)
		if m == nil && got != nil || m != nil && (len(got) != 1 || !strings.Contains(got[0], m[1])) {
			t.Errorf("line %d: want %q, got %q", i+1, m, got)
		}
	}
}

func TestCheckReportsBrokenPackage(t *testing.T) {
	if _, err := Check(t.Context(), ".", "./testdata/none"); err == nil {
		t.Error("no error")
	}
}
