//! Operations on Serif's packed UTF-8 columns. Decline malformed spans so
//! Python retains its normal decoding errors.
use crate::buffers::read;
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyTuple};

#[pyfunction]
pub fn string_boundary<'py>(
    py: Python<'py>,
    data: &[u8],
    offsets: PyBuffer<u32>,
    pattern: &[u8],
    suffix: bool,
) -> PyResult<Option<Bound<'py, PyBytes>>> {
    let offsets = read(&offsets, "offsets")?;
    let Ok(text) = std::str::from_utf8(data) else {
        return Ok(None);
    };
    let mut flags = Vec::with_capacity(offsets.len().saturating_sub(1));
    for pair in offsets.windows(2) {
        let Some(row) = text.get(pair[0] as usize..pair[1] as usize) else {
            return Ok(None);
        };
        let matches = if suffix {
            row.as_bytes().ends_with(pattern)
        } else {
            row.as_bytes().starts_with(pattern)
        };
        flags.push(u8::from(matches));
    }
    Ok(Some(PyBytes::new(py, &flags)))
}

/// An explicit, nonempty separator has the same literal splitting rules
/// in Python and Rust, including leading, trailing and adjacent separators.
#[pyfunction]
pub fn string_split<'py>(
    py: Python<'py>,
    data: &[u8],
    offsets: PyBuffer<u32>,
    separator: &str,
) -> PyResult<Option<Bound<'py, PyTuple>>> {
    if separator.is_empty() {
        return Ok(None);
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return Ok(None);
    };
    // Snapshot mutable offsets before allocating Python lists.
    let offsets = read(&offsets, "offsets")?.to_vec();
    let mut rows = Vec::with_capacity(offsets.len().saturating_sub(1));
    let mut parts = Vec::new();
    for pair in offsets.windows(2) {
        let Some(row) = text.get(pair[0] as usize..pair[1] as usize) else {
            return Ok(None);
        };
        parts.extend(row.split(separator));
        rows.push(PyList::new(py, parts.drain(..))?);
    }
    Ok(Some(PyTuple::new(py, rows)?))
}
