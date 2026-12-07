//! File I/O failures name the operation and leave the existing object in place.
use super::*;
use tempfile::tempdir;
use tinystoragedrivers_types::ErrorKind;

#[test]
fn listing_a_regular_file_as_a_directory_is_a_backend_error() {
    let directory = tempdir().unwrap();
    let file = directory.path().join("not-a-dir");
    fs::write(&file, b"x").unwrap();
    let error = files_with_suffix(&file, ".json").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Backend);
    assert_eq!(error.message(), "file storage could not list a directory");
}

#[test]
fn removing_a_directory_as_a_file_fails_and_keeps_it() {
    let directory = tempdir().unwrap();
    let nested = directory.path().join("nested");
    fs::create_dir(&nested).unwrap();
    let error = remove_optional(&nested).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Backend);
    assert_eq!(error.message(), "file storage could not remove a file");
    assert!(nested.is_dir());
}

#[test]
fn a_bare_name_lives_in_the_current_directory_and_a_root_has_no_parent() {
    assert_eq!(parent(Path::new("state.json")).unwrap(), Path::new("."));
    let error = parent(Path::new("/")).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Backend);
    assert_eq!(error.message(), "file storage path has no parent directory");
}
