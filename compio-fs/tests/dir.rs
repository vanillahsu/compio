use compio_fs::Dir;

#[compio_macros::test]
async fn open_dir() {
    let dir = Dir::open(".").await.unwrap();
    let meta = dir.dir_metadata().await.unwrap();
    assert!(meta.is_dir());
}

#[compio_macros::test]
async fn read_file() {
    let dir = Dir::open(".").await.unwrap();
    let contents = dir.read("Cargo.toml").await.unwrap();

    let file = dir.open_file("Cargo.toml").await.unwrap();
    let meta = file.metadata().await.unwrap();
    assert!(meta.is_file());
    assert_eq!(contents.len() as u64, meta.len());
}

#[compio_macros::test]
async fn write_file() {
    let temp = tempfile::tempdir().unwrap();
    let dir = Dir::open(temp.path()).await.unwrap();
    for len in [3, 524_289, (1 << 20) + 1, 0] {
        dir.write("file", vec![1; len]).await.unwrap();
        assert!(dir.read("file").await.unwrap() == vec![1; len]);
        assert!(std::fs::read(temp.path().join("file")).unwrap() == vec![1; len]);
    }
    dir.read("missing").await.unwrap_err();
}

#[compio_macros::test]
async fn rename() {
    let dir = Dir::open(".").await.unwrap();
    dir.create_dir("test").await.unwrap();
    dir.rename("test", &dir, "test2").await.unwrap();
    assert!(dir.open_dir("test").await.is_err());
    let test2 = dir.open_dir("test2").await.unwrap();
    drop(test2);
    dir.remove_dir("test2").await.unwrap();
    assert!(dir.open_dir("test2").await.is_err());
}

/// It is not the directory itself.
#[cfg(unix)]
#[compio_macros::test]
async fn metadata_of_empty_path() {
    let dir = Dir::open(".").await.unwrap();
    for res in [dir.metadata("").await, dir.symlink_metadata("").await] {
        assert_eq!(
            res.map(|meta| meta.len()).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
    }
}

/// The paths are relative to the directory.
#[compio_macros::test]
async fn create_dir_all() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("file"), b"").unwrap();
    let dir = Dir::open(temp.path()).await.unwrap();
    for path in ["a/b/c", "a/b/c", "a/x/y", "d", ""] {
        dir.create_dir_all(path).await.unwrap();
        assert!(temp.path().join(path).is_dir());
    }
    for path in ["file", "file/a"] {
        dir.create_dir_all(path).await.unwrap_err();
    }
    let path = temp.path().join("absolute").join("a");
    dir.create_dir_all(&path).await.unwrap();
    assert!(path.is_dir());
}
