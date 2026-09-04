//! Platform proof for making recovery-marker namespace changes durable.

#[cfg(windows)]
#[test]
fn raw_directory_handle_supports_sync_all() {
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt;

    // FILE_FLAG_BACKUP_SEMANTICS is required by CreateFileW for directories.
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

    let run_dir = tempfile::tempdir().unwrap();
    let raw_dir = run_dir.path().join("raw");
    std::fs::create_dir(&raw_dir).unwrap();

    let directory = OpenOptions::new()
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(&raw_dir)
        .expect("open raw directory with backup semantics");
    directory
        .sync_all()
        .expect("FlushFileBuffers must support the raw directory handle");
}
