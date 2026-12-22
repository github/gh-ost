/*
   Copyright 2022 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package metrics

import (
	"net"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestNewClient_NoAddr_ReturnsNoopSingleton(t *testing.T) {
	c, err := NewClient("", []string{"env:test"}, "gh_ost.")
	if err != nil {
		t.Fatal(err)
	}
	if c != Noop || c.sd != nil {
		t.Fatalf("expected Noop singleton without statsd connection, got %p sd=%v", c, c.sd)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMergeTagSlices(t *testing.T) {
	tests := []struct {
		name    string
		global  []string
		perCall []string
		want    []string
	}{
		{"nil_global", nil, []string{"k:v"}, []string{"k:v"}},
		{"empty_extra", []string{"env:prod"}, nil, []string{"env:prod"}},
		{"combined", []string{"env:prod"}, []string{"shard:1"}, []string{"env:prod", "shard:1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := mergeTagSlices(tt.global, tt.perCall)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("got %#v want %#v", got, tt.want)
			}
		})
	}
}

func mergeTagSlices(global, perCall []string) []string {
	if len(global) == 0 {
		return perCall
	}
	if len(perCall) == 0 {
		return global
	}
	out := make([]string, 0, len(global)+len(perCall))
	return append(append(out, global...), perCall...)
}

// Reserved characters in table names must not split or inject tags on the wire.
func TestBinlogTableTagOnWire(t *testing.T) {
	// The client adds tags and fields from these variables; clear them so the
	// packet below is exact.
	for _, name := range []string{"DD_ENTITY_ID", "DD_ENV", "DD_SERVICE", "DD_VERSION", "DD_CARDINALITY", "DATADOG_CARDINALITY"} {
		t.Setenv(name, "")
	}
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c, err := NewClient(conn.LocalAddr().String(), nil, "gh_ost.")
	if err != nil {
		t.Fatal(err)
	}
	RecordBinlogRowsEventConsumed(c, "a,b:x|c", "insert")
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	buf := make([]byte, 1024)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := conn.ReadFrom(buf)
	if err != nil {
		t.Fatal(err)
	}
	want := "gh_ost.binlog_events:1|c|#type:consumed,table:a%2Cb:x%7Cc,binlog_event_type:insert"
	if got := strings.TrimSpace(string(buf[:n])); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
