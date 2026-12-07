package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestBrevInstances(t *testing.T) {
	for _, tt := range []struct {
		name     string
		output   string
		exitCode int
		want     []string
		wantErr  bool
	}{
		{
			name: "workspace names only",
			output: `{"workspaces":[
				{"name":"brev-job-142961616173","id":"2ttn8esev","status":"RUNNING","build_status":"COMPLETED","shell_status":"READY","health_status":"HEALTHY","instance_type":"g5.xlarge","instance_kind":"gpu","gpu":"A10G"},
				{"name":"unrelated-instance","status":"RUNNING"},
				{"name":"brev-job-42","status":"STOPPED"}
			]}`,
			want: []string{"brev-job-142961616173", "brev-job-42"},
		},
		{name: "empty list", output: `{"workspaces":[]}`},
		{name: "malformed JSON", output: `{"workspaces":`, wantErr: true},
		{name: "omitted inventory", output: `{}`, wantErr: true},
		{name: "null inventory", output: `{"workspaces":null}`, wantErr: true},
		{name: "wrong shape", output: `{"workspaces":"unexpected"}`, wantErr: true},
		{name: "table output", output: "brev-job-42 RUNNING COMPLETED READY", wantErr: true},
		{name: "CLI failure", output: `{"workspaces":[]}`, exitCode: 1, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			argsPath := filepath.Join(dir, "args")
			outputPath := filepath.Join(dir, "output")
			t.Setenv("BREV_TEST_ARGS", argsPath)
			t.Setenv("BREV_TEST_OUTPUT", outputPath)
			if err := os.WriteFile(outputPath, []byte(tt.output), 0600); err != nil {
				t.Fatal(err)
			}
			brev := filepath.Join(dir, "brev")
			script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > \"$BREV_TEST_ARGS\"\ncat \"$BREV_TEST_OUTPUT\"\nexit %d\n", tt.exitCode)
			if err := os.WriteFile(brev, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}

			s := &server{brev: brev}
			names, err := s.brevInstances(context.Background())
			if (err != nil) != tt.wantErr {
				t.Fatalf("brevInstances error = %v, want error %v", err, tt.wantErr)
			}
			if !slices.Equal(names, tt.want) {
				t.Errorf("names = %q, want %q", names, tt.want)
			}
			for _, name := range names {
				if _, ok := jobIDFromName(name); !ok {
					t.Errorf("returned name %q cannot be reconciled", name)
				}
			}
			args, err := os.ReadFile(argsPath)
			if err != nil {
				t.Fatal(err)
			}
			if string(args) != "ls\n--json\n" {
				t.Errorf("brev arguments = %q, want ls --json", args)
			}
		})
	}
}
