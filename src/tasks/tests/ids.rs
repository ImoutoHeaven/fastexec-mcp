use super::*;

#[test]
fn epoch_is_8_crockford_characters_and_differs_between_servers() {
    let epoch = new_epoch().unwrap();
    assert_eq!(epoch.len(), 8, "{epoch}");
    assert!(epoch.bytes().all(|b| ALPHABET.contains(&b)), "{epoch}");
    assert_ne!(epoch, new_epoch().unwrap());
    assert!(is_valid_task_id(&task_id(&epoch, 1)));
    assert!(is_valid_task_id(&task_id(&epoch, u64::MAX)));
    for malformed in [
        "",
        "t1",
        "foo-bar",
        "7yfh1xz-1",
        "7yfh1xz30-1",
        "7yfh1xz3-",
        "7yfh1xz3-1.abcd",
    ] {
        assert!(!is_valid_task_id(malformed), "{malformed}");
    }
}

#[test]
fn uncertain_membership_never_kills_a_kept_tree_or_shortens_a_successful_cleanup() {
    for listed in [Some(Vec::new()), None] {
        let unknown = listed.is_none();
        let (leftovers, kept, error) = root_leftovers(true, listed, || panic!("keepTree"));
        assert!(leftovers.is_empty());
        assert_eq!(kept, unknown);
        assert!(error.is_none());
    }
    let (_, kept, error) = root_leftovers(false, None, || Ok(()));
    assert!(!kept);
    assert!(error.is_none());
}

#[test]
fn task_ids_carry_the_epoch_and_never_repeat() {
    let epoch = new_epoch().unwrap();
    let first = task_id(&epoch, 1);
    let second = task_id(&epoch, 2);
    assert_eq!(first, format!("{epoch}-1"));
    assert_eq!(second, format!("{epoch}-2"));
    assert_ne!(first, second);
    assert_ne!(task_id(&epoch, 1), task_id(&new_epoch().unwrap(), 1));
}
