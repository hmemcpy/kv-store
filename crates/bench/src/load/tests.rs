use super::*;

#[test]
fn stateless_mix_vectors_are_stable() {
    assert_eq!(mix(1), 0x5692161d100b05e5);
    assert_eq!(mix(0x9e3779b97f4a7c15), 0xe220a8397b1dcdaf);
}
