//! Neumaier compensated sum over float64 buffers.
use crate::buffers::{mask_bytes, read};
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

#[derive(Clone, Copy, Default)]
pub(crate) struct Sum {
    total: f64,
    error: f64,
}

impl Sum {
    #[inline]
    pub(crate) fn add(&mut self, x: f64) {
        let a = self.total;
        let t = a + x;
        let (large, small) = if a.abs() >= x.abs() { (a, x) } else { (x, a) };
        self.error += (large - t) + small;
        self.total = t;
    }
}

#[pyfunction]
#[pyo3(signature = (values, validity=None))]
pub fn float_sum(
    values: PyBuffer<f64>,
    validity: Option<PyBuffer<u8>>,
) -> PyResult<Option<(f64, usize)>> {
    let data = read(&values, "values")?;
    let bits = validity.as_ref().map(|v| read(v, "validity")).transpose()?;
    if bits.is_some_and(|b| b.len() < mask_bytes(data.len())) {
        return Err(PyValueError::new_err("short validity bitmap"));
    }

    #[cfg(target_arch = "x86_64")]
    if data.len() >= 8 {
        if is_x86_feature_detected!("avx512f") {
            // SAFETY: CPU and OS support checked above.
            return Ok(unsafe { x86::avx512(data, bits) });
        }
        if is_x86_feature_detected!("avx2") {
            // SAFETY: CPU and OS support checked above.
            return Ok(unsafe { x86::avx2(data, bits) });
        }
    }
    Ok(portable(data, bits))
}

fn portable(data: &[f64], bits: Option<&[u8]>) -> Option<(f64, usize)> {
    if let Some(mask) = bits {
        let mut sum = Sum::default();
        let mut count = 0;
        for (i, &x) in data.iter().enumerate() {
            if mask[i / 8] & (1 << (i % 8)) != 0 {
                sum.add(x);
                count += 1;
            }
        }
        return sum.finish(count);
    }
    let mut lanes = [Sum::default(); 8];
    for chunk in data.as_chunks::<8>().0 {
        for (lane, &x) in lanes.iter_mut().zip(chunk) {
            lane.add(x);
        }
    }
    merge(
        lanes.map(|s| s.total),
        lanes.map(|s| s.error),
        data,
        None,
        0,
    )
}

impl Sum {
    fn finish(self, count: usize) -> Option<(f64, usize)> {
        self.total().map(|total| (total, count))
    }

    pub(crate) fn total(self) -> Option<f64> {
        // Nonfinite inputs and overflow poison compensation. Decline so
        // the next backend determines the result and any warnings.
        let result = self.total + self.error;
        result.is_finite().then_some(result)
    }
}

// Eight-lane implementations merge eight sums in lane order before the scalar tail.
// For masked chunks only the valid lanes contribute to the running count.
fn merge(
    totals: [f64; 8],
    errors: [f64; 8],
    data: &[f64],
    bits: Option<&[u8]>,
    mut count: usize,
) -> Option<(f64, usize)> {
    let mut sum = Sum::default();
    for (total, error) in totals.into_iter().zip(errors) {
        sum.add(total);
        sum.add(error);
    }
    let end = data.len() / 8 * 8;
    if bits.is_none() {
        count = end;
    }
    for (i, &x) in data[end..].iter().enumerate() {
        if bits.is_none_or(|mask| mask[end / 8] & (1 << i) != 0) {
            sum.add(x);
            count += 1;
        }
    }
    sum.finish(count)
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::merge;
    use std::arch::x86_64::*;

    // One Arrow validity byte covers exactly one AVX-512 register.
    #[target_feature(enable = "avx512f")]
    pub(super) unsafe fn avx512(data: &[f64], bits: Option<&[u8]>) -> Option<(f64, usize)> {
        let mut a = _mm512_setzero_pd();
        let mut error = a;
        let mut count = 0;
        for (i, chunk) in data.as_chunks::<8>().0.iter().enumerate() {
            // SAFETY: each chunk contains eight doubles; no alignment required.
            let x = unsafe {
                if let Some(mask) = bits {
                    let b = mask[i];
                    count += b.count_ones() as usize;
                    _mm512_maskz_loadu_pd(b, chunk.as_ptr())
                } else {
                    _mm512_loadu_pd(chunk.as_ptr())
                }
            };
            let t = _mm512_add_pd(a, x);
            let ge = _mm512_cmp_pd_mask::<_CMP_GE_OQ>(_mm512_abs_pd(a), _mm512_abs_pd(x));
            let large = _mm512_mask_blend_pd(ge, x, a);
            let small = _mm512_mask_blend_pd(ge, a, x);
            let residual = _mm512_add_pd(_mm512_sub_pd(large, t), small);
            error = _mm512_add_pd(error, residual);
            a = t;
        }
        let mut totals = [0.; 8];
        let mut errors = [0.; 8];
        // SAFETY: both destinations hold a full register.
        unsafe {
            _mm512_storeu_pd(totals.as_mut_ptr(), a);
            _mm512_storeu_pd(errors.as_mut_ptr(), error);
        }
        merge(totals, errors, data, bits, count)
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn avx2(data: &[f64], bits: Option<&[u8]>) -> Option<(f64, usize)> {
        let mut a = [_mm256_setzero_pd(); 2];
        let mut error = a;
        let sign = _mm256_set1_pd(-0.);
        let flags = _mm256_set_epi64x(8, 4, 2, 1);
        let mut count = 0;
        for (i, chunk) in data.as_chunks::<8>().0.iter().enumerate() {
            let byte = bits.map(|mask| mask[i]);
            if let Some(b) = byte {
                count += b.count_ones() as usize;
            }
            for k in 0..2 {
                // SAFETY: each half of this chunk contains four doubles.
                let x = unsafe {
                    let ptr = chunk.as_ptr().add(4 * k);
                    if let Some(b) = byte {
                        let nibble = _mm256_set1_epi64x((b >> (4 * k)) as i64);
                        let active = _mm256_cmpeq_epi64(_mm256_and_si256(nibble, flags), flags);
                        _mm256_maskload_pd(ptr, active)
                    } else {
                        _mm256_loadu_pd(ptr)
                    }
                };
                let t = _mm256_add_pd(a[k], x);
                let ge = _mm256_cmp_pd::<_CMP_GE_OQ>(
                    _mm256_andnot_pd(sign, a[k]),
                    _mm256_andnot_pd(sign, x),
                );
                let large = _mm256_blendv_pd(x, a[k], ge);
                let small = _mm256_blendv_pd(a[k], x, ge);
                let residual = _mm256_add_pd(_mm256_sub_pd(large, t), small);
                error[k] = _mm256_add_pd(error[k], residual);
                a[k] = t;
            }
        }
        let mut totals = [0.; 8];
        let mut errors = [0.; 8];
        for k in 0..2 {
            // SAFETY: each destination has four doubles at each offset.
            unsafe {
                _mm256_storeu_pd(totals.as_mut_ptr().add(4 * k), a[k]);
                _mm256_storeu_pd(errors.as_mut_ptr().add(4 * k), error[k]);
            }
        }
        merge(totals, errors, data, bits, count)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn check(data: &[f64], bits: Option<&[u8]>, expected: Option<(f64, usize)>) {
        assert_eq!(portable(data, bits), expected);
        #[cfg(target_arch = "x86_64")]
        {
            // SAFETY: exercise each implementation only on supported CPUs.
            if is_x86_feature_detected!("avx2") {
                assert_eq!(unsafe { x86::avx2(data, bits) }, expected);
            }
            if is_x86_feature_detected!("avx512f") {
                assert_eq!(unsafe { x86::avx512(data, bits) }, expected);
            }
        }
    }

    #[test]
    fn masks_and_tails() {
        for b in 0..=255u8 {
            let bits = [b, !b, b];
            let data: Vec<_> = (0..23)
                .map(|i| {
                    if bits[i / 8] & (1 << (i % 8)) == 0 {
                        f64::NAN
                    } else {
                        (i + 1) as f64
                    }
                })
                .collect();
            for n in 0..=data.len() {
                let known = data[..n].iter().filter(|x| x.is_finite());
                check(
                    &data[..n],
                    Some(&bits),
                    Some((known.clone().sum(), known.count())),
                );
            }
        }
    }

    #[test]
    fn cancellation_and_nonfinite() {
        let data = [1e16, 1., -1e16].repeat(10000);
        check(&data, None, Some((10000., 30000)));
        for bad in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, f64::MAX] {
            let mut data = [0.; 16];
            data[0] = bad;
            data[8] = bad;
            check(&data, None, None);
            check(&data, Some(&[1, 1]), None);
        }
    }
}
