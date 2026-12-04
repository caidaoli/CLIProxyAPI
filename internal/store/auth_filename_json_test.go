package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestStoresSaveAppendsJSONSuffixWhenFileNameEmpty(t *testing.T) {
	const bareID = "350086000118450207"
	const wantFileName = bareID + ".json"

	t.Run("git", func(t *testing.T) {
		root := t.TempDir()
		remoteDir := setupGitRemoteRepository(t, root, "master", testBranchSpec{name: "master", contents: "init\n"})
		gitStore := NewGitTokenStore(remoteDir, "", "", "")
		authDir := filepath.Join(root, "workspace", "auths")
		gitStore.SetBaseDir(authDir)
		if errEnsure := gitStore.EnsureRepository(); errEnsure != nil {
			t.Fatalf("EnsureRepository: %v", errEnsure)
		}

		record := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "tok-git"},
		}
		savedPath, errSave := gitStore.Save(context.Background(), record)
		if errSave != nil {
			t.Fatalf("GitTokenStore.Save error: %v", errSave)
		}
		wantPath := filepath.Join(authDir, wantFileName)
		if savedPath != wantPath {
			t.Fatalf("GitTokenStore.Save path = %q, want %q", savedPath, wantPath)
		}
		if record.FileName != wantFileName {
			t.Fatalf("record.FileName = %q, want %q", record.FileName, wantFileName)
		}
		if _, errStat := os.Stat(filepath.Join(authDir, bareID)); !os.IsNotExist(errStat) {
			t.Fatalf("extensionless file should not exist, stat err = %v", errStat)
		}
		listed, errList := gitStore.List(context.Background())
		if errList != nil {
			t.Fatalf("GitTokenStore.List error: %v", errList)
		}
		if len(listed) != 1 || listed[0].FileName != wantFileName {
			t.Fatalf("GitTokenStore.List = %#v, want 1 record with FileName=%q", listed, wantFileName)
		}
	})

	t.Run("postgres", func(t *testing.T) {
		authDir := filepath.Join(t.TempDir(), "auths")
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		var persistedID string
		pgStore := &PostgresStore{
			authDir: authDir,
			cfg:     PostgresStoreConfig{AuthTable: "auth_tokens"},
			persistAuthFn: func(_ context.Context, relID string, _ []byte) error {
				persistedID = relID
				return nil
			},
		}
		record := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "tok-pg"},
		}
		savedPath, errSave := pgStore.Save(context.Background(), record)
		if errSave != nil {
			t.Fatalf("PostgresStore.Save error: %v", errSave)
		}
		wantPath := filepath.Join(authDir, wantFileName)
		if savedPath != wantPath {
			t.Fatalf("PostgresStore.Save path = %q, want %q", savedPath, wantPath)
		}
		if record.FileName != wantFileName {
			t.Fatalf("record.FileName = %q, want %q", record.FileName, wantFileName)
		}
		if persistedID != wantFileName {
			t.Fatalf("persisted relID = %q, want %q", persistedID, wantFileName)
		}
		if _, errStat := os.Stat(filepath.Join(authDir, bareID)); !os.IsNotExist(errStat) {
			t.Fatalf("extensionless file should not exist, stat err = %v", errStat)
		}
	})

	t.Run("object", func(t *testing.T) {
		authDir := filepath.Join(t.TempDir(), "auths")
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		var uploadedKey string
		objStore := &ObjectTokenStore{
			authDir: authDir,
			cfg:     ObjectStoreConfig{Bucket: "bucket"},
			putObjectFn: func(_ context.Context, key string, _ []byte, _ string) error {
				uploadedKey = key
				return nil
			},
		}
		record := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "tok-obj"},
		}
		savedPath, errSave := objStore.Save(context.Background(), record)
		if errSave != nil {
			t.Fatalf("ObjectTokenStore.Save error: %v", errSave)
		}
		wantPath := filepath.Join(authDir, wantFileName)
		if savedPath != wantPath {
			t.Fatalf("ObjectTokenStore.Save path = %q, want %q", savedPath, wantPath)
		}
		if record.FileName != wantFileName {
			t.Fatalf("record.FileName = %q, want %q", record.FileName, wantFileName)
		}
		if uploadedKey != "auths/"+wantFileName {
			t.Fatalf("uploaded key = %q, want %q", uploadedKey, "auths/"+wantFileName)
		}
	})
}

func TestStoresLegacyExtensionlessMigrationCoexistingDeleteAndAbsoluteID(t *testing.T) {
	const bareID = "123"
	const jsonID = "123.json"

	t.Run("git legacy cleanup, coexisting delete, and absolute id symmetry", func(t *testing.T) {
		root := t.TempDir()
		remoteDir := setupGitRemoteRepository(t, root, "master", testBranchSpec{name: "master", contents: "init\n"})
		gitStore := NewGitTokenStore(remoteDir, "", "", "")
		authDir := filepath.Join(root, "workspace", "auths")
		gitStore.SetBaseDir(authDir)
		if errEnsure := gitStore.EnsureRepository(); errEnsure != nil {
			t.Fatalf("EnsureRepository: %v", errEnsure)
		}
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}

		// 1. Save migrates legacy extensionless file.
		legacyPath := filepath.Join(authDir, bareID)
		if errWrite := os.WriteFile(legacyPath, []byte(`{"type":"xiaoyiwork","access_token":"old"}`), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		rec := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new"},
		}
		if savedPath, errSave := gitStore.Save(context.Background(), rec); errSave != nil || savedPath != filepath.Join(authDir, jsonID) {
			t.Fatalf("Save = (%q, %v), want %q", savedPath, errSave, filepath.Join(authDir, jsonID))
		}
		if _, errStat := os.Stat(legacyPath); !os.IsNotExist(errStat) {
			t.Fatalf("legacy file %q should be removed after Save, stat err=%v", legacyPath, errStat)
		}

		// 2. When both bare and json coexist, Delete(bareID) removes only bareID.
		if errWrite := os.WriteFile(legacyPath, []byte(`{"type":"xiaoyiwork","access_token":"old"}`), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		if errDel := gitStore.Delete(context.Background(), bareID); errDel != nil {
			t.Fatalf("Delete(bareID) error = %v", errDel)
		}
		if _, errStat := os.Stat(legacyPath); !os.IsNotExist(errStat) {
			t.Fatalf("legacy file should be deleted, stat err=%v", errStat)
		}
		if _, errStat := os.Stat(filepath.Join(authDir, jsonID)); errStat != nil {
			t.Fatalf("canonical json file must remain intact: %v", errStat)
		}

		// 3. Absolute bare ID Save + Delete symmetry.
		absBareID := filepath.Join(authDir, "abs-123")
		absRec := &cliproxyauth.Auth{
			ID:       absBareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "abs"},
		}
		savedAbs, errSaveAbs := gitStore.Save(context.Background(), absRec)
		if errSaveAbs != nil || savedAbs != absBareID+".json" {
			t.Fatalf("Save(abs) = (%q, %v), want %q", savedAbs, errSaveAbs, absBareID+".json")
		}
		if errDelAbs := gitStore.Delete(context.Background(), absRec.ID); errDelAbs != nil {
			t.Fatalf("Delete(abs) error = %v", errDelAbs)
		}
		if _, errStat := os.Stat(absBareID + ".json"); !os.IsNotExist(errStat) {
			t.Fatalf("absolute json file should be deleted, stat err=%v", errStat)
		}
	})

	t.Run("postgres legacy cleanup, coexisting delete, and absolute id symmetry", func(t *testing.T) {
		authDir := filepath.Join(t.TempDir(), "auths")
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		rows := map[string]string{
			bareID: `{"type":"xiaoyiwork","access_token":"old"}`,
		}
		pgStore := &PostgresStore{
			authDir: authDir,
			cfg:     PostgresStoreConfig{AuthTable: "auth_tokens"},
			persistAuthFn: func(_ context.Context, relID string, data []byte) error {
				rows[relID] = string(data)
				return nil
			},
			deleteAuthFn: func(_ context.Context, relID string) (int64, error) {
				if _, ok := rows[relID]; ok {
					delete(rows, relID)
					return 1, nil
				}
				return 0, nil
			},
		}

		// 1. Save migrates local legacy file and deletes legacy DB row.
		legacyPath := filepath.Join(authDir, bareID)
		if errWrite := os.WriteFile(legacyPath, []byte(rows[bareID]), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		rec := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new"},
		}
		if _, errSave := pgStore.Save(context.Background(), rec); errSave != nil {
			t.Fatalf("PostgresStore.Save error: %v", errSave)
		}
		if _, exists := rows[bareID]; exists {
			t.Fatalf("legacy DB row %q should be removed after Save, rows=%v", bareID, rows)
		}
		if _, exists := rows[jsonID]; !exists {
			t.Fatalf("canonical DB row %q missing, rows=%v", jsonID, rows)
		}
		if _, errStat := os.Stat(legacyPath); !os.IsNotExist(errStat) {
			t.Fatalf("legacy local file should be removed, stat err=%v", errStat)
		}

		// 2. Coexisting DB-only legacy row + canonical json row: Delete(bareID) removes only bareID.
		rows[bareID] = `{"type":"xiaoyiwork","access_token":"old"}`
		if errDel := pgStore.Delete(context.Background(), bareID); errDel != nil {
			t.Fatalf("Delete(bareID) error = %v", errDel)
		}
		if _, exists := rows[bareID]; exists {
			t.Fatalf("legacy DB row %q should be deleted, rows=%v", bareID, rows)
		}
		if _, exists := rows[jsonID]; !exists {
			t.Fatalf("canonical DB row %q must remain intact, rows=%v", jsonID, rows)
		}
		if _, errStat := os.Stat(filepath.Join(authDir, jsonID)); errStat != nil {
			t.Fatalf("canonical local file must remain intact: %v", errStat)
		}

		// 3. Absolute bare ID Save + Delete symmetry.
		absBareID := filepath.Join(authDir, "abs-123")
		absRec := &cliproxyauth.Auth{
			ID:       absBareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "abs"},
		}
		savedAbs, errSaveAbs := pgStore.Save(context.Background(), absRec)
		if errSaveAbs != nil || savedAbs != absBareID+".json" {
			t.Fatalf("Save(abs) = (%q, %v), want %q", savedAbs, errSaveAbs, absBareID+".json")
		}
		if errDelAbs := pgStore.Delete(context.Background(), absRec.ID); errDelAbs != nil {
			t.Fatalf("Delete(abs) error = %v", errDelAbs)
		}
		if _, exists := rows["abs-123.json"]; exists {
			t.Fatalf("abs-123.json DB row should be deleted, rows=%v", rows)
		}
		if _, errStat := os.Stat(absBareID + ".json"); !os.IsNotExist(errStat) {
			t.Fatalf("abs-123.json local file should be deleted, stat err=%v", errStat)
		}

		// 4. DB-only legacy row (no local spool file) is also cleaned up on Save.
		rows["db-only-456"] = `{"type":"xiaoyiwork","access_token":"old-db-only"}`
		dbOnlyRec := &cliproxyauth.Auth{
			ID:       "db-only-456",
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new-db-only"},
		}
		if _, errSaveDBOnly := pgStore.Save(context.Background(), dbOnlyRec); errSaveDBOnly != nil {
			t.Fatalf("PostgresStore.Save(db-only) error: %v", errSaveDBOnly)
		}
		if _, exists := rows["db-only-456"]; exists {
			t.Fatalf("DB-only legacy row should be removed after Save, rows=%v", rows)
		}
		if _, exists := rows["db-only-456.json"]; !exists {
			t.Fatalf("canonical DB row db-only-456.json missing, rows=%v", rows)
		}
	})

	t.Run("object legacy remote cleanup, coexisting delete, and absolute id symmetry", func(t *testing.T) {
		authDir := filepath.Join(t.TempDir(), "auths")
		if errMkdir := os.MkdirAll(authDir, 0o700); errMkdir != nil {
			t.Fatal(errMkdir)
		}
		objects := map[string]string{
			"auths/" + bareID: `{"type":"xiaoyiwork","access_token":"old"}`,
		}
		objStore := &ObjectTokenStore{
			authDir: authDir,
			cfg:     ObjectStoreConfig{Bucket: "bucket"},
			putObjectFn: func(_ context.Context, key string, data []byte, _ string) error {
				objects[key] = string(data)
				return nil
			},
			deleteObjectFn: func(_ context.Context, key string) error {
				delete(objects, key)
				return nil
			},
		}

		// 1. Save removes both local legacy file and remote legacy object.
		legacyPath := filepath.Join(authDir, bareID)
		if errWrite := os.WriteFile(legacyPath, []byte(objects["auths/"+bareID]), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		rec := &cliproxyauth.Auth{
			ID:       bareID,
			Provider: "xiaoyiwork",
			Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new"},
		}
		if _, errSave := objStore.Save(context.Background(), rec); errSave != nil {
			t.Fatalf("ObjectTokenStore.Save error: %v", errSave)
		}
		if _, exists := objects["auths/"+bareID]; exists {
			t.Fatalf("remote legacy object should be deleted after Save, objects=%v", objects)
		}
		if _, exists := objects["auths/"+jsonID]; !exists {
			t.Fatalf("remote canonical object missing, objects=%v", objects)
		}
		if _, errStat := os.Stat(legacyPath); !os.IsNotExist(errStat) {
			t.Fatalf("local legacy file should be removed, stat err=%v", errStat)
		}

		// 2. When both bare and json files coexist, Delete(bareID) removes only bareID locally and remotely.
		if errWrite := os.WriteFile(legacyPath, []byte(`{"type":"xiaoyiwork","access_token":"old"}`), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		objects["auths/"+bareID] = `{"type":"xiaoyiwork","access_token":"old"}`
		if errDel := objStore.Delete(context.Background(), bareID); errDel != nil {
			t.Fatalf("ObjectTokenStore.Delete(bareID) error: %v", errDel)
		}
		if _, exists := objects["auths/"+bareID]; exists {
			t.Fatalf("remote legacy object should be deleted, objects=%v", objects)
		}
		if _, exists := objects["auths/"+jsonID]; !exists {
			t.Fatalf("remote canonical object must remain intact, objects=%v", objects)
		}
		if _, errStat := os.Stat(filepath.Join(authDir, jsonID)); errStat != nil {
			t.Fatalf("local canonical file must remain intact: %v", errStat)
		}

		// 3. When only canonical json exists, Delete(bareID) falls back to deleting json.
		if errDel := objStore.Delete(context.Background(), bareID); errDel != nil {
			t.Fatalf("second ObjectTokenStore.Delete(bareID) error: %v", errDel)
		}
		if _, exists := objects["auths/"+jsonID]; exists {
			t.Fatalf("remote canonical object should be deleted on fallback, objects=%v", objects)
		}
		if _, errStat := os.Stat(filepath.Join(authDir, jsonID)); !os.IsNotExist(errStat) {
			t.Fatalf("local canonical file should be deleted on fallback, stat err=%v", errStat)
		}

		// 4. If remote legacy deletion fails during Save, local legacy mirror must remain
		// so a subsequent Delete(bareID) still targets bareID instead of canonical json.
		failRemoteDelete := true
		objStore.deleteObjectFn = func(_ context.Context, key string) error {
			if failRemoteDelete {
				return context.DeadlineExceeded
			}
			delete(objects, key)
			return nil
		}
		if errWrite := os.WriteFile(legacyPath, []byte(`{"type":"xiaoyiwork","access_token":"old"}`), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		objects["auths/"+bareID] = `{"type":"xiaoyiwork","access_token":"old"}`
		if _, errSave := objStore.Save(context.Background(), rec); errSave != nil {
			t.Fatalf("ObjectTokenStore.Save(fail remote legacy delete) error: %v", errSave)
		}
		if _, errStat := os.Stat(legacyPath); errStat != nil {
			t.Fatalf("local legacy file must remain when remote delete fails: %v", errStat)
		}
		if _, exists := objects["auths/"+bareID]; !exists {
			t.Fatalf("remote legacy object should still exist after failed delete")
		}
		if _, exists := objects["auths/"+jsonID]; !exists {
			t.Fatalf("remote canonical object should be uploaded")
		}
		failRemoteDelete = false
		if errDel := objStore.Delete(context.Background(), bareID); errDel != nil {
			t.Fatalf("ObjectTokenStore.Delete(bareID) after failed remote cleanup error: %v", errDel)
		}
		if _, exists := objects["auths/"+bareID]; exists {
			t.Fatalf("remote legacy object should now be deleted, objects=%v", objects)
		}
		if _, exists := objects["auths/"+jsonID]; !exists {
			t.Fatalf("remote canonical object must remain intact, objects=%v", objects)
		}
		if _, errStat := os.Stat(filepath.Join(authDir, jsonID)); errStat != nil {
			t.Fatalf("local canonical file must remain intact: %v", errStat)
		}
	})
}

func TestStoresDeferLegacyExtensionlessCleanup(t *testing.T) {
	const bareID = "account"
	const jsonID = bareID + ".json"
	const legacyJSON = `{"type":"xiaoyiwork","access_token":"old"}`

	check := func(t *testing.T, store cliproxyauth.Store, authDir string, hasLocalLegacy bool, assertRemote func(string, bool)) {
		t.Helper()
		legacyPath := filepath.Join(authDir, bareID)
		canonicalPath := filepath.Join(authDir, jsonID)
		assertState := func(legacy, canonical bool) {
			t.Helper()
			if legacy && hasLocalLegacy {
				assertLocalFileContents(t, legacyPath, legacyJSON)
			} else if _, err := os.Stat(legacyPath); !os.IsNotExist(err) {
				t.Fatalf("legacy path %q should be absent: %v", legacyPath, err)
			}
			if canonical {
				assertLocalJSONValue(t, canonicalPath, "access_token", "new")
			} else if _, err := os.Stat(canonicalPath); !os.IsNotExist(err) {
				t.Fatalf("canonical path %q should be absent: %v", canonicalPath, err)
			}
			assertRemote(bareID, legacy)
			assertRemote(jsonID, canonical)
		}
		for _, commit := range []bool{false, true} {
			var cleanups []func()
			ctx := cliproxyauth.WithDeferredLegacyAuthCleanup(context.Background(), func(cleanup func()) {
				cleanups = append(cleanups, cleanup)
			})
			record := &cliproxyauth.Auth{
				ID:       bareID,
				Provider: "xiaoyiwork",
				Metadata: map[string]any{"type": "xiaoyiwork", "access_token": "new"},
			}
			if _, errSave := store.Save(ctx, record); errSave != nil {
				t.Fatalf("Save: %v", errSave)
			}
			assertState(true, true)
			if commit {
				for _, cleanup := range cleanups {
					cleanup()
				}
			} else if errDelete := store.Delete(ctx, jsonID); errDelete != nil {
				t.Fatalf("roll back canonical record: %v", errDelete)
			}
			assertState(!commit, commit)
		}
	}

	t.Run("git", func(t *testing.T) {
		workspace := t.TempDir()
		remoteDir := setupGitRemoteRepository(t, workspace, "master", testBranchSpec{name: "master", contents: "init\n"})
		store := NewGitTokenStore(remoteDir, "", "", "")
		authDir := filepath.Join(workspace, "workspace", "auths")
		store.SetBaseDir(authDir)
		if errEnsure := store.EnsureRepository(); errEnsure != nil {
			t.Fatal(errEnsure)
		}
		legacyPath := filepath.Join(authDir, bareID)
		if errWrite := os.WriteFile(legacyPath, []byte(legacyJSON), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		if errPersist := store.PersistAuthFiles(context.Background(), "Seed legacy auth", legacyPath); errPersist != nil {
			t.Fatal(errPersist)
		}
		check(t, store, authDir, true, func(id string, want bool) {
			assertRemoteTreePath(t, remoteDir, "master", filepath.Join("auths", id), want)
		})
	})

	for _, test := range []struct {
		name           string
		hasLocalLegacy bool
	}{
		{name: "postgres with mirror", hasLocalLegacy: true},
		{name: "postgres without mirror"},
	} {
		t.Run(test.name, func(t *testing.T) {
			authDir := t.TempDir()
			if test.hasLocalLegacy {
				if errWrite := os.WriteFile(filepath.Join(authDir, bareID), []byte(legacyJSON), 0o600); errWrite != nil {
					t.Fatal(errWrite)
				}
			}
			rows := map[string]string{bareID: legacyJSON}
			store := &PostgresStore{
				authDir: authDir,
				persistAuthFn: func(_ context.Context, id string, data []byte) error {
					rows[id] = string(data)
					return nil
				},
				deleteAuthFn: func(_ context.Context, id string) (int64, error) {
					if _, ok := rows[id]; ok {
						delete(rows, id)
						return 1, nil
					}
					return 0, nil
				},
			}
			check(t, store, authDir, test.hasLocalLegacy, func(id string, want bool) {
				if _, got := rows[id]; got != want {
					t.Fatalf("database row %q exists = %v, want %v", id, got, want)
				}
			})
		})
	}

	t.Run("object", func(t *testing.T) {
		authDir := t.TempDir()
		if errWrite := os.WriteFile(filepath.Join(authDir, bareID), []byte(legacyJSON), 0o600); errWrite != nil {
			t.Fatal(errWrite)
		}
		objects := map[string]string{"auths/" + bareID: legacyJSON}
		store := &ObjectTokenStore{
			authDir: authDir,
			putObjectFn: func(_ context.Context, key string, data []byte, _ string) error {
				objects[key] = string(data)
				return nil
			},
			deleteObjectFn: func(_ context.Context, key string) error {
				delete(objects, key)
				return nil
			},
		}
		check(t, store, authDir, true, func(id string, want bool) {
			if _, got := objects["auths/"+id]; got != want {
				t.Fatalf("object %q exists = %v, want %v", id, got, want)
			}
		})
	})
}
