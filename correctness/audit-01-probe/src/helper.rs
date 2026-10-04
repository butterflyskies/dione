async fn save_attachment(
    inbox_dir: &Utf8Path,
    safe_name: &str,
    bytes: &[u8],
) -> io::Result<Utf8PathBuf> {
    let mut suffix = 0u64;
    loop {
        let dest = inbox_dir.join(if suffix == 0 {
            safe_name.to_owned()
        } else {
            format!("{suffix}-{safe_name}")
        });
        let mut file = match tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&dest)
            .await
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                suffix += 1;
                continue;
            }
            Err(error) => return Err(error),
        };
        let written = async {
            file.write_all(bytes).await?;
            file.flush().await
        }
        .await;
        if let Err(error) = written {
            drop(file);
            let _ = tokio::fs::remove_file(&dest).await;
            return Err(error);
        }
        return Ok(dest);
    }
}
