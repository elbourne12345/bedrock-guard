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

// DebugStatsForTest exposes read-only map counts for quiescent pruning and LRU bounds tests.
func DebugStatsForTest(m *MemoryLedger) (trackedKeys, windowKeys, remoteSyncedKeys, keyLocks, activeTickets int) {
	m.keyLocksMu.Lock()
	kl := len(m.keyLocks)
	m.keyLocksMu.Unlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.trackedKeys), len(m.keyWindows), len(m.remoteSynced), kl, len(m.activeTickets)
}

func (m *MemoryLedger) DebugStatsForTest() (trackedKeys, windowKeys, remoteSyncedKeys, keyLocks, activeTickets int) {
	return DebugStatsForTest(m)
}
