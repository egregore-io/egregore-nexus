use super::*;

#[cfg(unix)]
#[test]
fn provisioning_never_clobbers_an_existing_key() {
    let owned_home = tempfile::tempdir().unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(owned_home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let home = owned_home.path().canonicalize().unwrap();
    assert!(
        proxy_owned_path_metadata(&home, true).unwrap().is_dir(),
        "valid owner-private canonical home fixture"
    );
    let path = home
        .as_path()
        .join("plugins/egregore.proxy/grants/fixture/control.key");
    let mut possible = false;
    provision_key(
        home.as_path(),
        &path,
        &[1; 32],
        now() + 10000,
        &mut possible,
    )
    .unwrap();
    assert!(possible);
    let mut possible = false;
    assert!(provision_key(
        home.as_path(),
        &path,
        &[2; 32],
        now() + 10000,
        &mut possible
    )
    .is_err());
    assert_eq!(std::fs::read(&path).unwrap(), vec![1; 32]);
    assert_eq!(
        std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
        1
    );
}

#[cfg(unix)]
#[test]
fn registration_pre_effect_symlink_refusal_is_known_and_does_not_touch_target() {
    let owned_home = tempfile::tempdir().unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(owned_home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let home = owned_home.path().canonicalize().unwrap();
    assert!(
        proxy_owned_path_metadata(&home, true).unwrap().is_dir(),
        "valid owner-private canonical home fixture"
    );
    let outside = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(outside.path(), home.as_path().join("plugins")).unwrap();
    let path = home
        .as_path()
        .join("plugins/egregore.proxy/grants/fixture/control.key");
    let mut possible = false;
    assert!(provision_key(
        home.as_path(),
        &path,
        &[1; 32],
        now() + 10000,
        &mut possible
    )
    .is_err());
    assert!(
        !possible,
        "EEXIST on a pre-existing symlink is known no-effect, not an uncertain publication"
    );
    assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
}

#[cfg(unix)]
#[test]
fn an_expired_claim_cannot_begin_private_directory_publication() {
    let owned_home = tempfile::tempdir().unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(owned_home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let home = owned_home.path().canonicalize().unwrap();
    assert!(
        proxy_owned_path_metadata(&home, true).unwrap().is_dir(),
        "valid owner-private canonical home fixture"
    );
    let path = home
        .as_path()
        .join("plugins/egregore.proxy/grants/fixture/control.key");
    let mut possible = false;
    assert!(provision_key(home.as_path(), &path, &[1; 32], now() - 1, &mut possible).is_err());
    assert!(!possible);
    assert_eq!(std::fs::read_dir(home.as_path()).unwrap().count(), 0);
}

#[cfg(unix)]
#[test]
fn preexisting_private_parents_still_arm_key_publication_and_preserve_no_clobber() {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let owned_home = tempfile::tempdir().unwrap();
    std::fs::set_permissions(owned_home.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let home = owned_home.path().canonicalize().unwrap();
    let parent = home.join("plugins/egregore.proxy/grants/fixture");
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&parent)
        .unwrap();
    let path = parent.join("control.key");
    let mut possible = false;
    provision_key(&home, &path, &[3; 32], now() + 10000, &mut possible).unwrap();
    assert!(
        possible,
        "key publication is effectful even with pre-existing parents"
    );
    assert_eq!(std::fs::read(&path).unwrap(), vec![3; 32]);
    let mut possible = false;
    assert!(provision_key(&home, &path, &[4; 32], now() + 10000, &mut possible).is_err());
    assert!(
        possible,
        "the private publisher may have created a temporary file before EEXIST"
    );
    assert_eq!(std::fs::read(&path).unwrap(), vec![3; 32]);
    assert_eq!(std::fs::read_dir(&parent).unwrap().count(), 1);
}
