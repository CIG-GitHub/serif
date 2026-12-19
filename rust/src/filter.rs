use crate::buffers::{read, write};
use pyo3::buffer::{Element, PyBuffer};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

fn filter<T: Element + Copy>(
    values: PyBuffer<T>,
    mask: PyBuffer<u8>,
    mut output: PyBuffer<T>,
) -> PyResult<()> {
    // Reject overlapping buffers before borrowing the destination mutably.
    let start = output.buf_ptr() as usize;
    let end = start + output.len_bytes();
    let overlaps = |ptr: usize, len| start < ptr + len && ptr < end;
    if overlaps(values.buf_ptr() as usize, values.len_bytes())
        || overlaps(mask.buf_ptr() as usize, mask.len_bytes())
    {
        return Err(PyValueError::new_err("overlapping filter buffers"));
    }
    let values = read(&values, "values")?;
    let mask = read(&mask, "mask")?;
    let out = write(&mut output, "output")?;
    if values.len() != mask.len() {
        return Err(PyValueError::new_err("filter mask length mismatch"));
    }
    #[cfg(target_arch = "x86_64")]
    let (values, mask, out) = if mask.len() >= 32
        && std::mem::size_of::<T>() == 8
        && is_x86_feature_detected!("avx512f")
        && is_x86_feature_detected!("popcnt")
    {
        // SAFETY: CPU features checked above. Equal input lengths and 64-bit lanes.
        let (read, written) = unsafe { compact(values, mask, out) };
        (&values[read..], &mask[read..], &mut out[written..])
    } else {
        (values, mask, out)
    };
    // Overwrite rejected lanes in place. Only advance on a match, avoiding
    // a data-dependent branch for random masks. Stop writing once full.
    let mut pos = 0;
    for (&value, &keep) in values.iter().zip(mask) {
        if pos < out.len() {
            out[pos] = value;
        }
        pos += usize::from(keep != 0);
    }
    if pos != out.len() {
        return Err(PyValueError::new_err("filter output length mismatch"));
    }
    Ok(())
}

// Both i64 and f64 are copied bit-for-bit, including NaN payloads.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,popcnt")]
unsafe fn compact<T>(values: &[T], mask: &[u8], out: &mut [T]) -> (usize, usize) {
    use std::arch::x86_64::*;

    let mut written = 0;
    let mut blocks = mask.chunks_exact(8);
    for (i, block) in blocks.by_ref().enumerate() {
        if out.len() - written < 8 {
            return (i * 8, written);
        }
        // SAFETY: a complete mask block covers exactly eight input lanes.
        let bytes = _mm_loadl_epi64(block.as_ptr().cast());
        let lanes = _mm512_cvtepu8_epi64(bytes);
        let keep = _mm512_cmpneq_epi64_mask(lanes, _mm512_setzero_si512());
        // A full store is safe while eight output slots remain. Unselected
        // lanes are overwritten by subsequent stores or the scalar tail.
        let data = _mm512_loadu_si512(values.as_ptr().add(i * 8).cast());
        let packed = _mm512_maskz_compress_epi64(keep, data);
        _mm512_storeu_si512(out.as_mut_ptr().add(written).cast(), packed);
        written += keep.count_ones() as usize;
    }
    (mask.len() - blocks.remainder().len(), written)
}

#[pyfunction]
pub fn filter_int64(
    values: PyBuffer<i64>,
    mask: PyBuffer<u8>,
    output: PyBuffer<i64>,
) -> PyResult<()> {
    filter(values, mask, output)
}

#[pyfunction]
pub fn filter_float64(
    values: PyBuffer<f64>,
    mask: PyBuffer<u8>,
    output: PyBuffer<f64>,
) -> PyResult<()> {
    filter(values, mask, output)
}
