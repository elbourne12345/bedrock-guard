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
