use capsid_core::testing::Result;

use super::*;

#[test]
fn test_a_key_maps_to_one_valid_instance_name() -> Result {
    let class = Name::create("chat")?;
    let room = instance_name(&class, "room-42")?;
    assert_eq!(room, instance_name(&class, "room-42")?);
    assert_ne!(room, instance_name(&class, "room-43")?);
    assert!(room.as_str().starts_with("chat-"));
    assert!(instance_name(&class, "bad/key").is_err());
    assert!(instance_name(&class, "").is_err());
    Ok(())
}

fn class(definition: serde_json::Value) -> Result<ClassSpec> {
    Ok(serde_json::from_value(definition)?)
}

#[test]
fn test_a_class_is_backed_by_an_image_or_a_script() -> Result {
    let image = class(serde_json::json!({"name":"chat","image":"python","port":8080}))?;
    image.validate()?;
    assert!(matches!(
        image.backing()?,
        Backing::Image {
            image: "python",
            ..
        }
    ));
    assert_eq!(image.storage_limit_mib(), None);
    assert_eq!(image.idle_ms(), DEFAULT_SANDBOX_IDLE_MS);

    let script = class(serde_json::json!({"name":"rooms","script":"chat","export":"Room"}))?;
    script.validate()?;
    assert!(matches!(
        script.backing()?,
        Backing::Script { export: "Room", .. }
    ));
    assert_eq!(script.shard_count(), DEFAULT_SHARDS);
    assert_eq!(script.storage_limit_mib(), Some(DEFAULT_STORAGE_MIB));
    assert_eq!(script.idle_ms(), DEFAULT_OBJECT_IDLE_MS);
    assert!(script.run(Name::create("probe")?, None).is_err());

    let sized = class(serde_json::json!({
        "name":"rooms","script":"chat","export":"Room","shards":1024,"storage_mib":10240
    }))?;
    sized.validate()?;
    assert_eq!(sized.shard_count(), MAX_SHARDS);
    assert_eq!(sized.fencing(), Fencing::Shard);

    // An image class with storage keeps it in shards, which its
    // sandboxes write, each fenced by its key's generation.
    let stored = class(serde_json::json!({
        "name":"chat","image":"python","port":8080,"storage_mib":16,"shards":8
    }))?;
    stored.validate()?;
    assert!(stored.has_shards() && !image.has_shards());
    assert_eq!(stored.shard_count(), 8);
    assert_eq!(stored.fencing(), Fencing::Key);
    Ok(())
}

#[test]
fn test_a_class_refuses_both_backings_none_and_the_other_backings_fields() -> Result {
    for definition in [
        serde_json::json!({"name":"x","image":"python","port":8080,"script":"chat","export":"Room"}),
        serde_json::json!({"name":"x"}),
        serde_json::json!({"name":"x","image":"python"}),
        serde_json::json!({"name":"x","script":"chat"}),
        serde_json::json!({"name":"x","image":"python","port":8080,"export":"Room"}),
        serde_json::json!({"name":"x","image":"python","port":8080,"shards":4}),
        serde_json::json!({"name":"x","image":"python","port":8080,"storage_mib":8,"shards":0}),
        serde_json::json!({
            "name":"x","image":"python","port":8080,"placement":{"spread":"zone"}
        }),
        serde_json::json!({
            "name":"x","image":"python","port":8080,"placement":{"max_per_worker":1}
        }),
        serde_json::json!({"name":"x","script":"chat","export":"Room","port":8080}),
        serde_json::json!({"name":"x","script":"chat","export":"Room","argv":["/bin/sh"]}),
        serde_json::json!({"name":"x","script":"chat","export":"Room","serial":true}),
        serde_json::json!({"name":"x","script":"chat","export":"Room","idle":"checkpoint"}),
        serde_json::json!({"name":"x","script":"chat","export":"Room","runtime":"gvisor"}),
        serde_json::json!({"name":"x","script":"chat","export":"Room","egress":"public"}),
        serde_json::json!({
            "name":"x","script":"chat","export":"Room","volume":{"size_mib":64,"path":"/data"}
        }),
        serde_json::json!({"name":"x","script":"chat","export":"Room","shards":0}),
        serde_json::json!({"name":"x","script":"chat","export":"Room","shards":1025}),
        serde_json::json!({"name":"x","script":"chat","export":"Room","storage_mib":0}),
        serde_json::json!({"name":"x","script":"chat","export":"Room","storage_mib":10241}),
        serde_json::json!({"name":"x","script":"chat","export":"default"}),
        serde_json::json!({"name":"x","script":"chat","export":"9Lives"}),
        serde_json::json!({"name":"x","script":"chat","export":"Room-1"}),
    ] {
        assert!(
            class(definition.clone())?.validate().is_err(),
            "accepted {definition}"
        );
    }

    let mut serial = class(serde_json::json!({"name":"x","image":"python","port":8080}))?;
    serial.serial = true;
    serial.storage_mib = Some(64);
    serial.validate()?;
    Ok(())
}

#[test]
fn test_a_key_hashes_to_the_same_shard_everywhere() {
    assert_eq!(shard_of("room-42", 64), 25);
    assert_eq!(shard_of("room-43", 64), 32);
    assert_eq!(shard_of("a", 1024), 663);
    assert_eq!(shard_of("chat", 7), 0);
    assert_eq!(shard_of("room-42", 1), 0);
}

#[test]
fn test_a_target_names_a_class_and_a_key() -> Result {
    assert_eq!(parse_target("chat/room.42")?, ("chat", "room.42"));
    assert!(parse_target("chat").is_err());
    assert!(parse_target("chat/a/b").is_err());
    Ok(())
}
