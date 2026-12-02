#![forbid(unsafe_code)]

use kv_store::{Key, Rejection, Value};
use std::collections::HashMap;

#[test]
fn payload_construction_preserves_bytes_and_bounds() -> Result<(), Rejection> {
    for bytes in [vec![], vec![0, 255, 13, 10, 7]] {
        // Capacity is not part of the logical size or the stored payload.
        let mut spare = Vec::with_capacity((1 << 20) + 1);
        spare.extend_from_slice(&bytes);
        let key = Key::new(spare)?;
        let mut spare = Vec::with_capacity(4096);
        spare.extend_from_slice(&bytes);
        let value = Value::new(spare)?;
        assert_eq!(key.as_bytes(), bytes);
        assert_eq!(value.as_bytes(), bytes);
        let cloned = key.clone();
        let map = HashMap::from([(key, value)]);
        assert_eq!(
            map.get(bytes.as_slice()).map(Value::as_bytes),
            Some(bytes.as_slice())
        );
        assert_eq!(cloned.as_bytes(), bytes);
    }
    assert_eq!(Key::new(vec![7; 1 << 20])?.as_bytes().len(), 1 << 20);
    assert_eq!(Key::new(vec![7; (1 << 20) + 1]), Err(Rejection::TooLarge));
    assert_eq!(Value::new(vec![9; 64 << 20])?.as_bytes().len(), 64 << 20);
    assert_eq!(
        Value::new(vec![9; (64 << 20) + 1]),
        Err(Rejection::TooLarge)
    );
    Ok(())
}
