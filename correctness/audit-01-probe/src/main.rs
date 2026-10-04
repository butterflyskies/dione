use camino::{Utf8Path, Utf8PathBuf};
use std::{collections::HashSet, io, sync::Arc};
use tokio::io::AsyncWriteExt;

include!("helper.rs");

#[tokio::main(worker_threads = 2)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let root = Utf8PathBuf::from(&args[1]);
    tokio::fs::create_dir_all(&root).await.unwrap();
    if args.get(2).is_some_and(|arg| arg == "write-failure") {
        let mut control = tokio::fs::OpenOptions::new().write(true).create_new(true)
            .open(root.join("control")).await.unwrap();
        let write = control.write_all(&[42; 32]).await;
        assert!(write.is_ok(), "small buffered write expected to complete before OS failure: {write:?}");
        let flush = control.flush().await;
        assert_eq!(flush.as_ref().unwrap_err().raw_os_error(), Some(27));
        drop(control);
        assert_eq!(tokio::fs::metadata(root.join("control")).await.unwrap().len(), 8);
        println!("CONTROL: write_all returned Ok; flush returned EFBIG; partial file contains 8 bytes");
        tokio::fs::write(root.join("image.png"), b"original").await.unwrap();
        let result = save_attachment(&root, "image.png", &[42; 32]).await;
        let error = result.expect_err("32-byte write must fail under 8-byte limit");
        assert_eq!(error.raw_os_error(), Some(27), "expected EFBIG");
        assert!(!root.join("1-image.png").exists(), "partial file was not removed");
        assert_eq!(tokio::fs::read(root.join("image.png")).await.unwrap(), b"original");
        let later = save_attachment(&root, "image.png", b"okay").await.unwrap();
        assert_eq!(later, root.join("1-image.png"));
        assert_eq!(tokio::fs::read(later).await.unwrap(), b"okay");
        println!("PASS: post-open EFBIG propagates, partial file removed, prior bytes preserved, later write succeeds");
        return;
    }
    tokio::fs::write(root.join("image.png"), b"original").await.unwrap();
    tokio::fs::create_dir(root.join("1-image.png")).await.unwrap();
    let outside = root.join("outside");
    tokio::fs::write(&outside, b"untouched").await.unwrap();
    std::os::unix::fs::symlink(&outside, root.join("2-image.png")).unwrap();
    let dangling = root.join("missing");
    std::os::unix::fs::symlink(&dangling, root.join("3-image.png")).unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(32));
    let mut jobs = tokio::task::JoinSet::new();
    for index in 0..32 {
        let root = root.clone();
        let barrier = barrier.clone();
        jobs.spawn(async move {
            barrier.wait().await;
            let payload = format!("payload-{index}");
            let path = save_attachment(&root, "image.png", payload.as_bytes()).await.unwrap();
            (path, payload)
        });
    }
    let mut paths = HashSet::new();
    while let Some(result) = jobs.join_next().await {
        let (path, expected) = result.unwrap();
        assert!(paths.insert(path.clone()));
        assert_eq!(tokio::fs::read_to_string(path).await.unwrap(), expected);
    }
    assert_eq!(paths.len(), 32);
    assert_eq!(tokio::fs::read(root.join("image.png")).await.unwrap(), b"original");
    assert!(root.join("1-image.png").is_dir());
    assert_eq!(tokio::fs::read(outside).await.unwrap(), b"untouched");
    assert!(!dangling.exists());
    assert!(root.join("2-image.png").is_symlink());
    assert!(root.join("3-image.png").is_symlink());
    println!("PASS: 32 concurrent saves have unique paths and exact bytes; prior file, directory, live and dangling symlinks preserved");
}
