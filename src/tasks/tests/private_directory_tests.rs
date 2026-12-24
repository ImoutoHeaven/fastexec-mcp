use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};

#[cfg(target_os = "linux")]
#[test]
fn stale_sweep_refuses_untrusted_entries_and_unsafe_parent() {
    let root = std::env::temp_dir().join(format!(
        "fastexec-sweep-test-{}-{}",
        std::process::id(),
        random_chars(12).unwrap()
    ));
    std::fs::create_dir(&root).unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    let prefix = dir_prefix();
    let valid = root.join(format!("{prefix}2147483647-0123456789ab"));
    let shared = root.join(format!("{prefix}2147483646-0123456789ab"));
    let target = root.join("target");
    let link = root.join(format!("{prefix}2147483645-0123456789ab"));
    let foreign = root.join(format!("{prefix}2147483644-0123456789ab"));
    let live = root.join(format!("{prefix}{}-0123456789ab", std::process::id()));
    let old_format = root.join(format!("{prefix}2147483643"));
    for dir in [&valid, &shared, &target, &foreign, &live, &old_format] {
        std::fs::create_dir(dir).unwrap();
    }
    std::fs::set_permissions(&valid, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&foreign, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&live, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&old_format, std::fs::Permissions::from_mode(0o700)).unwrap();
    // Exercise another owner's otherwise private directory when run as root.
    if unsafe { libc::geteuid() } == 0 {
        use std::os::unix::ffi::OsStrExt;
        let name = std::ffi::CString::new(foreign.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::chown(name.as_ptr(), 65534, 65534) }, 0);
    }
    symlink(&target, &link).unwrap();
    let sentinel = shared.join("sentinel");
    std::fs::write(&sentinel, "keep").unwrap();
    // An untrusted non-sticky shared parent is never swept, even for a valid leaf.
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o777)).unwrap();
    remove_stale_dirs(&root);
    assert!(valid.exists());
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    remove_stale_dirs(&root);
    assert!(!valid.exists(), "private stale directory should be retired");
    assert!(sentinel.exists(), "shared directory must not be removed");
    assert!(
        std::fs::symlink_metadata(&link).is_ok(),
        "symlink must not be removed"
    );
    assert!(target.exists());
    assert!(live.exists(), "live process logs must not be removed");
    assert!(
        old_format.exists(),
        "names without a nonce must be retained"
    );
    if unsafe { libc::geteuid() } == 0 {
        assert!(
            foreign.exists(),
            "another user's private directory must not be removed"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn stale_sweep_checks_ancestors_sticky_owner_and_new_names() {
    let root = std::env::temp_dir().join(format!(
        "fastexec-sweep-coverage-{}-{}",
        std::process::id(),
        random_chars(12).unwrap()
    ));
    std::fs::create_dir(&root).unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    let prefix = dir_prefix();
    let unsafe_ancestor = root.join("unsafe-ancestor");
    let inner = unsafe_ancestor.join("inner");
    std::fs::create_dir_all(&inner).unwrap();
    std::fs::set_permissions(&unsafe_ancestor, std::fs::Permissions::from_mode(0o777)).unwrap();
    std::fs::set_permissions(&inner, std::fs::Permissions::from_mode(0o700)).unwrap();
    let candidate = inner.join(format!("{prefix}2147483647-0123456789ab"));
    std::fs::create_dir(&candidate).unwrap();
    std::fs::set_permissions(&candidate, std::fs::Permissions::from_mode(0o700)).unwrap();
    remove_stale_dirs(&inner);
    assert!(candidate.exists(), "unsafe ancestor must prevent sweeping");

    let sticky = root.join("sticky");
    std::fs::create_dir(&sticky).unwrap();
    std::fs::set_permissions(&sticky, std::fs::Permissions::from_mode(0o1777)).unwrap();
    let good = sticky.join(format!("{prefix}2147483647-0123456789ab"));
    let short = sticky.join(format!("{prefix}2147483646-short"));
    let invalid = sticky.join(format!("{prefix}2147483645-0123456789a!"));
    for dir in [&good, &short, &invalid] {
        std::fs::create_dir(dir).unwrap();
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    remove_stale_dirs(&sticky);
    assert!(
        !good.exists(),
        "trusted sticky parent should allow safe cleanup"
    );
    assert!(
        short.exists() && invalid.exists(),
        "invalid suffixes must be retained"
    );

    if unsafe { libc::geteuid() } == 0 {
        use std::os::unix::ffi::OsStrExt;
        let foreign_sticky = root.join("foreign-sticky");
        std::fs::create_dir(&foreign_sticky).unwrap();
        std::fs::set_permissions(&foreign_sticky, std::fs::Permissions::from_mode(0o1777)).unwrap();
        let candidate = foreign_sticky.join(format!("{prefix}2147483647"));
        std::fs::create_dir(&candidate).unwrap();
        std::fs::set_permissions(&candidate, std::fs::Permissions::from_mode(0o700)).unwrap();
        let name = std::ffi::CString::new(foreign_sticky.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::chown(name.as_ptr(), 65534, 65534) }, 0);
        remove_stale_dirs(&foreign_sticky);
        assert!(
            candidate.exists(),
            "untrusted sticky owner must prevent sweeping"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn task_log_directories_refuse_shared_directories_and_symlinks() {
    let root = std::env::temp_dir().join(format!(
        "fastexec-private-test-{}-{}",
        std::process::id(),
        random_chars(12).unwrap()
    ));
    std::fs::create_dir(&root).unwrap();
    let shared = root.join("shared");
    std::fs::create_dir(&shared).unwrap();
    std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
    let target = root.join("target");
    std::fs::create_dir(&target).unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
    let link = root.join("link");
    symlink(&target, &link).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let _entered = runtime.enter();
    let shared_refused = Tasks::new_in(Limits::OFF, shared).is_err();
    let symlink_refused = Tasks::new_in(Limits::OFF, link).is_err();
    std::fs::remove_dir_all(root).unwrap();
    assert!(
        shared_refused,
        "a directory open to other users was accepted"
    );
    assert!(
        symlink_refused,
        "a symlink was accepted as a private log directory"
    );
}
