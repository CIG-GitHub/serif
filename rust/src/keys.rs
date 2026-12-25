//! Lossless mixed-radix encoding with shared bounds across input tables.
pub(crate) fn pack<const N: usize>(tables: [&[&[i64]]; N]) -> Option<[Vec<i64>; N]> {
    let width = tables.first()?.len();
    let lengths = tables.map(|cols| cols.first().map_or(0, |c| c.len()));
    if width < 2
        || tables
            .iter()
            .zip(lengths)
            .any(|(cols, n)| n == 0 || cols.len() != width || cols.iter().any(|c| c.len() != n))
    {
        return None;
    }
    let mut codes = lengths.map(|n| vec![0_i64; n]);
    let mut domain = 1_i64;
    for i in 0..width {
        let seed = tables[0][i][0];
        let (low, high) = tables
            .iter()
            .flat_map(|cols| cols[i])
            .fold((seed, seed), |(lo, hi), &v| (lo.min(v), hi.max(v)));
        let radix = high.checked_sub(low)?.checked_add(1)?;
        // The domain bounds every intermediate code, including the next digit.
        domain = domain.checked_mul(radix)?;
        for (output, cols) in codes.iter_mut().zip(tables) {
            for (code, &value) in output.iter_mut().zip(cols[i]) {
                *code = *code * radix + (value - low);
            }
        }
    }
    Some(codes)
}

#[test]
fn single_table_encoding() {
    assert_eq!(
        pack([&[&[-1, 0, -1], &[7, 7, 7], &[1, 0, 1]]]),
        Some([vec![1, 2, 1]])
    );
    assert!(pack([&[&[i64::MIN, 0], &[1, 2]]]).is_none());
    assert!(pack([&[&[0, i64::MAX / 2], &[0, 1]]]).is_none());
}
