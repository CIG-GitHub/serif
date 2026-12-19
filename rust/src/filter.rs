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
