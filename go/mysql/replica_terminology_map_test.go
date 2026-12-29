/*
   Copyright 2025 GitHub Inc.
	 See https://github.com/github/gh-ost/blob/master/LICENSE
*/

package mysql

import "testing"

func TestReplicaTermForMariaDB11KeepsLegacyTerms(t *testing.T) {
	tests := []string{
		"master status",
		"slave status",
		"Slave_IO_Running",
		"Seconds_Behind_Master",
	}

	version := "11.4.8-MariaDB-ubu2404-log"
	for _, term := range tests {
		if actual := ReplicaTermFor(version, term); actual != term {
			t.Fatalf("term %q: expected MariaDB to keep legacy term %q, got %q", term, term, actual)
		}
	}
}

func TestReplicaTermForMySQLVendorBuild(t *testing.T) {
	tests := []struct {
		version string
		want    string
	}{
		{"8.0.42-custom_build", "master status"},
		{"8.4.3-custom_build", "binary log status"},
		{"9.7.4-vendor_build-log", "binary log status"},
		{"8.4.0-rc", "master status"},
		{"unknown-vendor_build", "master status"},
	}
	for _, tt := range tests {
		t.Run(tt.version, func(t *testing.T) {
			if got := ReplicaTermFor(tt.version, "master status"); got != tt.want {
				t.Fatalf("ReplicaTermFor(%q, %q) = %q, want %q", tt.version, "master status", got, tt.want)
			}
		})
	}
}
