package state

import "testing"

func TestDataDirectoryLock(t *testing.T) {
	dir := t.TempDir()
	first, err := Lock(dir, "sandboxd.lock")
	if err != nil {
		t.Fatal(err)
	}
	if other, err := Lock(dir, "sandboxd.lock"); err == nil {
		other.Close()
		t.Fatal("second lock acquired")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Lock(dir, "sandboxd.lock")
	if err != nil {
		t.Fatal(err)
	}
	second.Close()
}
