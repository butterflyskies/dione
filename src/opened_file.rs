//! A file that is open, and where it really is. A path can lead to another
//! file between a check and the open, so checks go by what was opened.

use std::{
    fs::{self, File, Metadata, OpenOptions},
    io,
    path::{Path, PathBuf},
};

pub(crate) struct OpenedFile {
    pub file: File,
    /// The path of `file` itself, with every link followed.
    pub path: PathBuf,
    pub metadata: Metadata,
}

impl OpenedFile {
    /// Opens a regular file for reading. Anything else is an error, and so is a
    /// file that was replaced or removed meanwhile.
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let mut options = OpenOptions::new();
        options.read(true);
        // Without this, opening a pipe waits for a writer.
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::custom_flags(&mut options, libc::O_NONBLOCK);
        let file = options.open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "not a regular file",
            ));
        }
        let path = real_path(&file, path)?;
        #[cfg(unix)]
        if !same_file(&metadata, &fs::symlink_metadata(&path)?) {
            return Err(io::Error::other("the file was replaced while it was read"));
        }
        Ok(Self {
            file,
            path,
            metadata,
        })
    }
}

#[cfg(target_os = "linux")]
fn real_path(file: &File, _opened_as: &Path) -> io::Result<PathBuf> {
    use std::os::fd::AsRawFd as _;
    fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

/// Without `/proc`, a second look at the path. The caller compares the files,
/// so a path that leads elsewhere by now is refused.
#[cfg(not(target_os = "linux"))]
fn real_path(_file: &File, opened_as: &Path) -> io::Result<PathBuf> {
    fs::canonicalize(opened_as)
}

/// Whether both are one file, also under two names.
#[cfg(unix)]
pub(crate) fn same_file(one: &Metadata, other: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt as _;
    (one.dev(), one.ino()) == (other.dev(), other.ino())
}

/// This platform doesn't say, so only paths are compared.
#[cfg(not(unix))]
pub(crate) fn same_file(_one: &Metadata, _other: &Metadata) -> bool {
    false
}
