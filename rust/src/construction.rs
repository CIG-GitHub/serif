//! Validate exact builtins while filling a fresh, private storage buffer.
use crate::buffers::write;
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;
use pyo3::types::{PyFloat, PyInt, PyList};

// A false result leaves a partial buffer which the caller must discard.
#[pyfunction]
pub fn pack_int64(values: &Bound<'_, PyList>, mut output: PyBuffer<i64>) -> PyResult<bool> {
    let out = write(&mut output, "output")?;
    if values.len() != out.len() {
        return Ok(false);
    }
    let mut written = 0;
    for (slot, value) in out.iter_mut().zip(values.iter()) {
        if !value.is_exact_instance_of::<PyInt>() {
            return Ok(false);
        }
        let Ok(n) = value.extract::<i64>() else {
            return Ok(false);
        };
        *slot = n;
        written += 1;
    }
    Ok(written == out.len())
}

#[pyfunction]
pub fn pack_float64(values: &Bound<'_, PyList>, mut output: PyBuffer<f64>) -> PyResult<bool> {
    let out = write(&mut output, "output")?;
    if values.len() != out.len() {
        return Ok(false);
    }
    let mut written = 0;
    for (slot, value) in out.iter_mut().zip(values.iter()) {
        if !value.is_exact_instance_of::<PyFloat>() {
            return Ok(false);
        }
        *slot = value.extract::<f64>()?;
        written += 1;
    }
    Ok(written == out.len())
}
