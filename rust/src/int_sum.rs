//! Exact sums over signed 64-bit Serif buffers.
use crate::buffers::{mask_bytes, read};
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

#[pyfunction]
#[pyo3(signature = (values, validity=None))]
pub fn int_sum(values: PyBuffer<i64>, validity: Option<PyBuffer<u8>>) -> PyResult<i128> {
    let data = read(&values, "values")?;
    let bits = validity.as_ref().map(|v| read(v, "validity")).transpose()?;
    if bits.is_some_and(|b| b.len() < mask_bytes(data.len())) {
        return Err(PyValueError::new_err("short validity bitmap"));
    }
    #[cfg(target_arch = "x86_64")]
    if data.len() >= 8 {
        if is_x86_feature_detected!("avx512f") {
            // SAFETY: the processor and OS support AVX-512F.
            return Ok(unsafe { x86::avx512(data, bits) });
        }
        if is_x86_feature_detected!("avx2") {
            // SAFETY: the processor and OS support AVX2.
            return Ok(unsafe { x86::avx2(data, bits) });
        }
    }
    Ok(portable(data, bits))
}

/// Sum selected lanes directly. The byte mask uses nonzero for true.
#[pyfunction]
pub fn masked_int_sum(values: PyBuffer<i64>, mask: PyBuffer<u8>) -> PyResult<i128> {
    let data = read(&values, "values")?;
    let selected = read(&mask, "mask")?;
    if data.len() != selected.len() {
        return Err(PyValueError::new_err("filter mask length mismatch"));
    }
    Ok(data
        .iter()
        .zip(selected)
        .map(|(&x, &keep)| i128::from(if keep != 0 { x } else { 0 }))
        .sum())
}

// Even usize::MAX signed 64-bit values fit in an i128 sum.
fn portable(data: &[i64], bits: Option<&[u8]>) -> i128 {
    if let Some(mask) = bits {
        data.iter()
            .enumerate()
            .filter(|(i, _)| mask[i / 8] & (1 << (i % 8)) != 0)
            .map(|(_, &x)| i128::from(x))
            .sum()
    } else {
        data.iter().copied().map(i128::from).sum()
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::portable;
    use std::arch::x86_64::*;

    // Split x into an unsigned low word and a signed high word. At most
    // 2^31 words per block keeps even the horizontal totals within i64.
    // Blocks start on a validity byte boundary.
    const BLOCK: usize = if cfg!(test) { 16 } else { 1 << 31 };

    #[target_feature(enable = "avx512f")]
    pub(super) unsafe fn avx512(data: &[i64], bits: Option<&[u8]>) -> i128 {
        let mut sum = 0i128;
        for (index, block) in data.chunks(BLOCK).enumerate() {
            let mask = bits.map(|b| &b[index * (BLOCK / 8)..]);
            let mut low = _mm512_setzero_si512();
            let mut high = low;
            let mut chunks = block.chunks_exact(8);
            for (i, chunk) in chunks.by_ref().enumerate() {
                // SAFETY: a full register is readable, with no alignment requirement.
                let x = unsafe {
                    if let Some(b) = mask {
                        _mm512_maskz_loadu_epi64(b[i], chunk.as_ptr())
                    } else {
                        _mm512_loadu_si512(chunk.as_ptr().cast())
                    }
                };
                low = _mm512_add_epi64(low, _mm512_and_si512(x, _mm512_set1_epi64(0xffff_ffff)));
                high = _mm512_add_epi64(high, _mm512_srai_epi64::<32>(x));
            }
            sum += i128::from(_mm512_reduce_add_epi64(low))
                + (i128::from(_mm512_reduce_add_epi64(high)) << 32);
            sum += portable(chunks.remainder(), mask.map(|b| &b[block.len() / 8..]));
        }
        sum
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn avx2(data: &[i64], bits: Option<&[u8]>) -> i128 {
        let mut sum = 0i128;
        let flags = _mm256_set_epi64x(8, 4, 2, 1);
        for (index, block) in data.chunks(BLOCK).enumerate() {
            let mask = bits.map(|b| &b[index * (BLOCK / 8)..]);
            let mut low = _mm256_setzero_si256();
            let mut high = low;
            let mut chunks = block.chunks_exact(8);
            for (i, chunk) in chunks.by_ref().enumerate() {
                for k in 0..2 {
                    // SAFETY: two disjoint four-element loads from a full chunk.
                    let x = unsafe {
                        let ptr = chunk.as_ptr().add(k * 4);
                        if let Some(b) = mask {
                            let nibble = _mm256_set1_epi64x((b[i] >> (4 * k)) as i64);
                            let active = _mm256_cmpeq_epi64(_mm256_and_si256(nibble, flags), flags);
                            _mm256_maskload_epi64(ptr, active)
                        } else {
                            _mm256_loadu_si256(ptr.cast())
                        }
                    };
                    low =
                        _mm256_add_epi64(low, _mm256_and_si256(x, _mm256_set1_epi64x(0xffff_ffff)));
                    // AVX2 lacks a signed 64-bit shift. Flip the sign bit
                    // after shifting and remove the bias once per block.
                    let biased =
                        _mm256_xor_si256(_mm256_srli_epi64::<32>(x), _mm256_set1_epi64x(1 << 31));
                    high = _mm256_add_epi64(high, biased);
                }
            }
            let mut lo = [0i64; 4];
            let mut hi = [0i64; 4];
            // SAFETY: each destination holds four i64 values.
            unsafe {
                _mm256_storeu_si256(lo.as_mut_ptr().cast(), low);
                _mm256_storeu_si256(hi.as_mut_ptr().cast(), high);
            }
            let lanes = block.len() - chunks.remainder().len();
            let signed_high = hi.iter().sum::<i64>() - ((lanes as i64) << 31);
            sum += i128::from(lo.iter().sum::<i64>()) + (i128::from(signed_high) << 32);
            sum += portable(chunks.remainder(), mask.map(|b| &b[block.len() / 8..]));
        }
        sum
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(values: &[i64], bits: Option<&[u8]>, expected: i128) {
        assert_eq!(portable(values, bits), expected);
        #[cfg(target_arch = "x86_64")]
        {
            // SAFETY: call each SIMD kernel only when supported.
            if is_x86_feature_detected!("avx2") {
                assert_eq!(unsafe { x86::avx2(values, bits) }, expected);
            }
            if is_x86_feature_detected!("avx512f") {
                assert_eq!(unsafe { x86::avx512(values, bits) }, expected);
            }
        }
    }

    #[test]
    fn exact_across_blocks_masks_and_tails() {
        let data = [
            i64::MIN,
            i64::MAX,
            -1,
            1,
            0,
            1 << 32,
            -(1 << 32),
            0xffff_ffff,
        ]
        .repeat(5);
        for n in 0..=data.len() {
            let values = &data[..n];
            check(values, None, values.iter().copied().map(i128::from).sum());
            for b in 0..=255u8 {
                let mask = [b, !b, b.rotate_left(1), b, !b];
                let expected = values
                    .iter()
                    .enumerate()
                    .map(|(i, &x)| {
                        if mask[i / 8] >> (i % 8) & 1 == 1 {
                            i128::from(x)
                        } else {
                            0
                        }
                    })
                    .sum();
                check(values, Some(&mask), expected);
            }
        }
        for x in [i64::MIN, i64::MAX] {
            check(&[x; 81], None, i128::from(x) * 81);
        }
    }
}
