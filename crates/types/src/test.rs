use crate::RecordId;
use uuid::Uuid;

#[test]
fn test_record_id() {
    let id = RecordId::new();
    assert!(!id.as_uuid().is_nil());
}

#[test]
fn record_ids_are_unique() {
    let first = RecordId::new();
    let second = RecordId::new();

    assert_ne!(first, second);
}

#[test]
fn record_id_conversion() {
    let original = RecordId::new();

    let uuid: Uuid = original.into();
    let restored = RecordId::from(uuid);

    assert_eq!(original, restored);
}
