use super::*;

use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn windows_sharing_violations_retry_until_publication_succeeds() {
    let attempts = AtomicUsize::new(0);
    let result = retry_av_transient(|| {
        if attempts.fetch_add(1, Ordering::SeqCst) < 2 {
            Err(io::Error::from_raw_os_error(32))
        } else {
            Ok(())
        }
    });
    assert!(result.is_ok());
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[test]
fn windows_non_av_errors_do_not_retry() {
    let attempts = AtomicUsize::new(0);
    let result: io::Result<()> = retry_av_transient(|| {
        attempts.fetch_add(1, Ordering::SeqCst);
        Err(io::Error::from_raw_os_error(87))
    });
    assert_eq!(result.unwrap_err().raw_os_error(), Some(87));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[test]
fn a_parent_component_in_a_namespace_path_is_refused_before_creation() {
    let dir = tempfile::tempdir().unwrap();
    let error = Namespace::open(&dir.path().join("..").join("escaped"), true)
        .err()
        .unwrap();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(error.to_string(), "ambiguous namespace component");
    assert!(!dir.path().parent().unwrap().join("escaped").exists());
}

#[test]
fn a_file_name_that_is_not_unicode_is_refused() {
    use std::os::windows::ffi::OsStringExt;
    let name = std::ffi::OsString::from_wide(&[0x0061, 0xD800]);
    let error = valid_leaf(Path::new(&name)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(error.to_string(), "invalid native file name");
    assert!(valid_leaf(Path::new("secrets.json")).is_ok());
}

#[test]
fn or_denied_reports_its_fixed_message_without_the_native_cause() {
    let error = Err::<(), _>("private native detail")
        .or_denied("cannot inspect effective user")
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(error.to_string(), "cannot inspect effective user");
    assert_eq!(Some(4).or_denied("unused").unwrap(), 4);
}
