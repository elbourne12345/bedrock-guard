package ledger

// SetJournalTestHook installs an optional test-only callback invoked around POSIX journal file replacement boundaries.
func SetJournalTestHook(fn func(stage, targetPath string)) {
	journalFileMu.Lock()
	journalTestHook = fn
	journalFileMu.Unlock()
}

// SetJournalDirSyncHook installs an optional test-only fault-injection hook invoked during parent-directory fsync.
func SetJournalDirSyncHook(fn func(dir string) error) {
	journalFileMu.Lock()
	journalDirSyncHook = fn
	journalFileMu.Unlock()
}

// ValidateJournalPayloadForTest invokes decodeAndValidateJournalBytes directly for fuzzing and schema tests.
func ValidateJournalPayloadForTest(raw []byte) (int, error) {
	entries, err := decodeAndValidateJournalBytes(raw)
	if err != nil {
		return 0, err
	}
	return len(entries), nil
}
