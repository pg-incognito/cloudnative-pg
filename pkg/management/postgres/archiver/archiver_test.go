/*
Copyright © contributors to CloudNativePG, established as
CloudNativePG a Series of LF Projects, LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

SPDX-License-Identifier: Apache-2.0
*/

package archiver

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	apiv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRenderCustomWALArchiveCommand(t *testing.T) {
	result := renderCustomWALArchiveCommand(
		"pgbackrest --stanza=main archive-push %p --wal=%f --relative=%r --pgdata=%d --literal=%%",
		"/var/lib/postgresql/data/pgdata",
		"pg_wal/000000010000000000000001",
		"/var/lib/postgresql/data/pgdata/pg_wal/000000010000000000000001",
	)

	expected := "pgbackrest --stanza=main archive-push " +
		"'/var/lib/postgresql/data/pgdata/pg_wal/000000010000000000000001' " +
		"--wal='000000010000000000000001' " +
		"--relative='pg_wal/000000010000000000000001' " +
		"--pgdata='/var/lib/postgresql/data/pgdata' " +
		"--literal=%"
	if result != expected {
		t.Fatalf("unexpected command:\nwant: %s\n got: %s", expected, result)
	}
}

func TestGetCustomWALArchiveCommand(t *testing.T) {
	cluster := &apiv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{
				customWALArchiveCommandAnnotation: "  pgbackrest --stanza=main archive-push %p  ",
			},
		},
	}

	result := getCustomWALArchiveCommand(cluster)
	if result != "pgbackrest --stanza=main archive-push %p" {
		t.Fatalf("unexpected command: %q", result)
	}
}

func TestRunCustomWALArchiveCommand(t *testing.T) {
	pgData := t.TempDir()
	walPath := filepath.Join(pgData, "pg_wal", "000000010000000000000001")
	if err := os.MkdirAll(filepath.Dir(walPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(walPath, []byte("wal"), 0o600); err != nil {
		t.Fatal(err)
	}

	outputPath := filepath.Join(t.TempDir(), "archived-wal-path")
	err := runCustomWALArchiveCommand(
		context.Background(),
		"printf %p > "+shellQuote(outputPath),
		pgData,
		"pg_wal/000000010000000000000001",
	)
	if err != nil {
		t.Fatal(err)
	}

	archivedPath, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(archivedPath) != walPath {
		t.Fatalf("unexpected WAL path: want %q, got %q", walPath, string(archivedPath))
	}
}
