use capsid_core::{Category, testing::Result, units::DAY_MS};
use capsid_model::{
    OperationKind,
    image::{
        steps::StepTarget,
        version::{KEPT_VERSIONS, NamedImage},
    },
};

use super::*;
use crate::testing::{self, image, image_id, new_instance};

fn add(store: &mut ControllerStore, name: &str, image: &Image) -> Result<Tagged> {
    let now = UnixMillis::now();
    let asked = VersionRequest::Build;
    Ok(store.add_image_version(RequestId::new(), name, asked, image, Origin::Import, now)?)
}

fn blobs(store: &ControllerStore) -> Result<BTreeSet<ContentDigest>> {
    Ok(store
        .list_image_records()?
        .iter()
        .flat_map(Image::blobs)
        .map(|blob| blob.digest)
        .collect())
}

fn names(images: &[NamedImage]) -> Vec<(&str, u32, bool)> {
    images
        .iter()
        .map(|image| (image.name.as_str(), image.current.number, image.foreign))
        .collect()
}

#[test]
fn test_a_name_moves_through_its_versions_and_back() -> Result {
    let mut store = testing::store()?;
    let now = UnixMillis::now();
    let first = add(&mut store, "app", &image('1', '0'))?;
    let second = add(&mut store, "app", &image('2', '0'))?;
    assert_eq!((first.number, second.number), (1, 2));
    // The same image makes nothing.
    assert_eq!(add(&mut store, "app", &image('2', '0'))?, second);

    let rollback = RollbackRequest {
        request_id: RequestId::new(),
        image: "app".to_owned(),
    };
    assert_eq!(store.rollback_image(&rollback, now)?, first);
    assert_eq!(store.rollback_image(&rollback, now)?, first);
    assert_eq!(store.find_image("app")?.image.id(), &image_id('1'));
    assert_eq!(store.find_image("app@2")?.image.id(), &image_id('2'));
    // The next version goes on counting.
    assert_eq!(add(&mut store, "app", &image('3', '0'))?.number, 3);
    assert_eq!(store.image_history("app")?.versions.len(), 3);
    Ok(())
}

#[test]
fn test_a_repeated_tag_finds_its_version_and_no_other_request_does() -> Result {
    let mut store = testing::store()?;
    let now = UnixMillis::now();
    for digit in ['1', '2'] {
        add(&mut store, "app", &image(digit, '0'))?;
    }
    let mut tag = TagRequest {
        request_id: RequestId::new(),
        image: "app@1".to_owned(),
        name: "stable".to_owned(),
    };
    let made = store.tag_image(&tag, now)?;
    assert_eq!(made.image, image_id('1'));
    store.remove_image("app@1")?;
    assert_eq!(store.tag_image(&tag, now)?, made);

    tag.image = "app@2".to_owned();
    let refused = store.tag_image(&tag, now).err().ok_or("tagged")?;
    assert_eq!(refused.category(), Category::Conflict);
    Ok(())
}

#[test]
fn test_a_project_sees_its_own_names_and_what_is_shared_with_it() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    let shop = testing::project(&mut store, "team/shop")?;
    let other = testing::project(&mut store, "other")?;
    store.set_scope(Scope::Project(team));
    add(&mut store, "base", &image('1', '0'))?;
    add(&mut store, "secret", &image('2', '0'))?;
    store.share_image("base", Share::Subtree)?;

    store.set_scope(Scope::Project(shop));
    assert_eq!(names(&store.list_images()?), [("base", 1, true)]);
    assert!(store.get_image("secret")?.is_none());
    assert!(store.get_image(&image_id('2').to_string())?.is_none());
    assert!(store.get_image(&image_id('1').to_string())?.is_some());
    let refused = store.remove_image("base").err().ok_or("removed")?;
    assert_eq!(refused.category(), Category::PermissionDenied);
    // Its own name comes before the shared one.
    add(&mut store, "base", &image('3', '0'))?;
    assert_eq!(names(&store.list_images()?), [("base", 1, false)]);
    assert_eq!(store.find_image("base")?.image.id(), &image_id('3'));

    store.set_scope(Scope::Project(other));
    assert!(store.list_images()?.is_empty());
    assert!(store.get_image("base")?.is_none());
    assert!(store.get_image(&image_id('1').to_string())?.is_none());

    // Everyone may use what is shared with the cluster, which keeps it.
    store.set_scope(Scope::Project(team));
    store.share_image("base", Share::Cluster)?;
    store.set_scope(Scope::Project(other));
    assert_eq!(names(&store.list_images()?), [("base", 1, true)]);
    let mut spec = testing::spec("web");
    spec.image = image_id('1');
    store.create_instance(new_instance(RequestId::new(), spec))?;
    store.set_scope(Scope::Project(team));
    let refused = store.remove_image("base").err().ok_or("removed")?;
    assert_eq!(refused.category(), Category::Conflict);
    Ok(())
}

#[test]
fn test_removal_spares_what_is_used_and_the_layers_of_others() -> Result {
    let mut store = testing::store()?;
    let now = UnixMillis::now();
    for (name, digit) in [("app", '1'), ("app", '2'), ("other", '3')] {
        add(&mut store, name, &image(digit, '0'))?;
    }
    let mut spec = testing::spec("web");
    spec.image = image_id('1');
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop, now)?;

    for used in ["app", "app@1"] {
        let refused = store.remove_image(used).err().ok_or("removed")?;
        assert_eq!(refused.category(), Category::Conflict);
        assert!(refused.to_string().contains("instances web"));
    }
    assert_eq!(
        names(&store.list_images()?),
        [("app", 2, false), ("other", 1, false)]
    );
    let pruned = store.prune_images(0, UnixMillis::now())?;
    assert_eq!(pruned.versions.len(), 1);

    // The image that only went by its name goes too, with its own layer.
    let later = now.after(2 * HOUR_MS);
    store.expire_images(later)?;
    let kept = blobs(&store)?;
    assert!(store.find_image_record(&image_id('3')).is_err());
    for digit in ['1', '2'] {
        for blob in image(digit, '0').blobs() {
            assert!(kept.contains(&blob.digest));
        }
    }
    assert_eq!(kept.len(), 7);
    Ok(())
}

#[test]
fn test_steps_are_kept_for_those_who_use_them() -> Result {
    let mut store = testing::store()?;
    let now = UnixMillis::now();
    let team = testing::project(&mut store, "team")?;
    let shop = testing::project(&mut store, "team/shop")?;
    let target = |step: &str, shared| StepTarget {
        key: ContentDigest::of(step.as_bytes()),
        shared,
    };
    let (own, shared) = (target("own", false), target("shared", true));
    store.set_scope(Scope::Project(team));
    store.add_image_step(&own, &image('1', '0'), now)?;
    store.add_image_step(&shared, &image('2', '0'), now)?;
    assert!(store.list_images()?.is_empty());

    // A project below finds only what is shared, also by its digest.
    store.set_scope(Scope::Project(shop));
    assert!(store.use_image_step(&own.key, now)?.is_none());
    assert!(store.get_image(&image_id('1').to_string())?.is_none());
    let later = now.after(20 * DAY_MS);
    let found = store.use_image_step(&shared.key, later)?.ok_or("no step")?;
    assert_eq!(found.image, image_id('2'));
    assert!(store.get_image(&found.image.to_string())?.is_some());

    // The step that nobody used goes with its image, unless something runs it.
    let month = now.after(31 * DAY_MS);
    store.set_scope(Scope::Project(team));
    store.expire_images(month)?;
    assert!(store.use_image_step(&own.key, month)?.is_none());
    assert!(store.find_image_record(&image_id('1')).is_err());
    assert!(store.find_image_record(&image_id('2')).is_ok());
    let mut spec = testing::spec("web");
    spec.image = image_id('2');
    store.create_instance(new_instance(RequestId::new(), spec))?;
    assert_eq!(store.prune_images(0, month)?.steps, 0);
    Ok(())
}

#[test]
fn test_old_versions_go_unless_something_runs_them() -> Result {
    let mut store = testing::store()?;
    let mut spec = testing::spec("web");
    spec.image = image_id('1');
    let digits = "0123456789abcdef";
    add(&mut store, "app", &image('0', '0'))?;
    add(&mut store, "app", &image('1', '0'))?;
    store.create_instance(new_instance(RequestId::new(), spec))?;
    for digit in digits.chars().skip(2).chain("0123".chars()) {
        add(&mut store, "app", &image(digit, '0'))?;
    }

    let numbers: Vec<u32> = store
        .image_history("app")?
        .versions
        .iter()
        .map(|version| version.number)
        .collect();
    let newest: Vec<u32> = (5..=20).rev().collect();
    assert_eq!(newest.len(), KEPT_VERSIONS);
    assert_eq!(numbers, [newest, vec![2]].concat());
    Ok(())
}
