// SPDX-License-Identifier: AGPL-3.0-only
//! Checks the workspace `bs58` encoder against a copy of the bs58 0.5.1 algorithm.

use bs58::encode::Error;

const BITCOIN: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
const RIPPLE: &[u8; 58] = b"rpshnaf39wBUDNEGHJKLM4PQRST7VWXYZ2bcdeCg65jkm8oFqi1tuvAxyz";

/// `encode_into` from bs58 0.5.1 (MIT or Apache-2.0, see `third_party/bs58`), unchanged except
/// for the alphabet type.
fn reference_encode_into(
    input: &[u8],
    output: &mut [u8],
    alpha: &[u8; 58],
) -> Result<usize, Error> {
    let mut index = 0;
    for &val in input {
        let mut carry = val as usize;
        for byte in &mut output[..index] {
            carry += (*byte as usize) << 8;
            *byte = (carry % 58) as u8;
            carry /= 58;
        }
        while carry > 0 {
            if index == output.len() {
                return Err(Error::BufferTooSmall);
            }
            output[index] = (carry % 58) as u8;
            index += 1;
            carry /= 58;
        }
    }

    for _ in input.iter().take_while(|v| **v == 0) {
        if index == output.len() {
            return Err(Error::BufferTooSmall);
        }
        output[index] = 0;
        index += 1;
    }

    for val in &mut output[..index] {
        *val = alpha[*val as usize];
    }

    output[..index].reverse();
    Ok(index)
}

fn reference_encode(input: &[u8], alpha: &[u8; 58]) -> String {
    let mut output = vec![0; input.len() + input.len().div_ceil(2)];
    let len = reference_encode_into(input, &mut output, alpha).expect("buffer fits");
    output.truncate(len);
    String::from_utf8(output).expect("alphabet is ASCII")
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 11
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }
}

/// Random, all-0xff and all-zero inputs with leading zero bytes; `few` keeps four shapes.
fn input_shapes(rng: &mut Rng, len: usize, few: bool) -> Vec<Vec<u8>> {
    let zero_counts: &[usize] = if few {
        &[0, 3]
    } else {
        &[0, 1, 2, 3, 4, 5, len / 2]
    };
    let mut shapes = Vec::new();
    for base in [rng.bytes(len), vec![0xff; len], vec![0; len]] {
        for &zeros in zero_counts {
            let mut input = base.clone();
            input[..zeros.min(len)].fill(0);
            shapes.push(input);
        }
    }
    shapes.dedup();
    shapes
}

fn assert_encodes_like_reference(input: &[u8]) {
    let expected = reference_encode(input, BITCOIN);
    let actual = bs58::encode(input).into_string();
    assert!(actual == expected, "len={} differs", input.len());
    assert_eq!(bs58::decode(&actual).into_vec().expect("decodes"), input);
}

#[test]
fn bs58_encode_matches_reference_at_boundary_lengths() {
    let mut rng = Rng(20_261_214);
    let lengths = (0..=300).chain([
        511, 512, 513, 1_023, 1_024, 1_025, 3_899, 3_900, 3_901, 4_096,
    ]);
    for len in lengths {
        for input in input_shapes(&mut rng, len, len > 300) {
            assert_encodes_like_reference(&input);
        }
    }
}

#[test]
fn bs58_encode_matches_reference_for_random_long_inputs() {
    let mut rng = Rng(5_340);
    for len in [10_240, 10_241, 10_242, 10_243] {
        assert_encodes_like_reference(&rng.bytes(len));
    }
    for _ in 0..12 {
        let len = 65 + (rng.next() % 10_176) as usize;
        let mut input = rng.bytes(len);
        let zeros = (rng.next() % 4) as usize;
        input[..zeros].fill(0);
        assert_encodes_like_reference(&input);
    }
}

#[test]
fn bs58_encode_targets_match_reference() {
    let mut rng = Rng(58);
    for len in [0, 1, 32, 64, 65, 66, 67, 68, 69, 200, 3_900] {
        for input in input_shapes(&mut rng, len, len > 300) {
            let expected = reference_encode(&input, BITCOIN);

            let mut string = "prefix ".to_string();
            bs58::encode(&input)
                .onto(&mut string)
                .expect("string grows");
            assert_eq!(string, format!("prefix {expected}"));

            let mut vec = b"prefix ".to_vec();
            bs58::encode(&input).onto(&mut vec).expect("vec grows");
            assert_eq!(vec, [b"prefix ", expected.as_bytes()].concat());

            assert_eq!(bs58::encode(&input).into_vec(), expected.as_bytes());
            assert_eq!(
                bs58::encode(&input)
                    .with_alphabet(bs58::Alphabet::RIPPLE)
                    .into_string(),
                reference_encode(&input, RIPPLE)
            );

            let mut fixed = "#".repeat(expected.len() + 3);
            let written = bs58::encode(&input).onto(fixed.as_mut_str()).unwrap();
            assert_eq!(written, expected.len());
            assert_eq!(fixed, format!("{expected}###"));

            // Short buffers keep the same partial writes as upstream.
            for size in [
                0,
                1,
                expected.len() + 3,
                expected.len(),
                expected.len().saturating_sub(1),
            ] {
                let mut actual = vec![b'#'; size];
                let mut reference = actual.clone();
                let result = bs58::encode(&input).onto(&mut actual[..]);
                assert_eq!(
                    result,
                    reference_encode_into(&input, &mut reference, BITCOIN)
                );
                assert_eq!(actual, reference, "len={len} buffer={size}");
            }
        }
    }
}
