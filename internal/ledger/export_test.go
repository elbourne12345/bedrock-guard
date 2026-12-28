package ledger

// SetJournalTestHook installs an optional test-only callback invoked around POSIX journal file replacement boundaries.
func SetJournalTestHook(fn func(stage, targetPath string)) {
	journalFileMu.Lock()
	journalTestHook = fn
	journalFileMu.Unlock()
}
