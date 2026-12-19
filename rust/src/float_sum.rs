//! Neumaier compensated sum over float64 buffers.
use crate::buffers::{mask_bytes, read};
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

#[derive(Clone, Copy, Default)]
struct Sum {
    total: f64,
    error: f64,
}

impl Sum {
    #[inline]
    fn add(&mut self, x: f64) {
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
    let mut sum = Sum::default();
    let mut count = 0;
    if let Some(bitmap) = validity {
        let bits = read(&bitmap, "validity")?;
        if bits.len() < mask_bytes(data.len()) {
            return Err(PyValueError::new_err("short validity bitmap"));
        }
        for (i, &x) in data.iter().enumerate() {
            if bits[i / 8] & (1 << (i % 8)) != 0 {
                sum.add(x);
                count += 1;
            }
        }
    } else {
        // Independent accumulators let LLVM vectorize without reassociation.
        let mut lanes = [Sum::default(); 8];
        let mut chunks = data.chunks_exact(8);
        for chunk in &mut chunks {
            for i in 0..8 {
                lanes[i].add(chunk[i]);
            }
        }
        for lane in lanes {
            sum.add(lane.total);
            sum.add(lane.error);
        }
        for &x in chunks.remainder() {
            sum.add(x);
        }
        count = data.len();
    }
    // Nonfinite inputs or overflow poison the compensation. Let the
    // existing backend decide the result and any warnings in that case.
    let result = sum.total + sum.error;
    Ok(result.is_finite().then_some((result, count)))
}
