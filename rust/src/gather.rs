//! Gather join columns and shared full-join keys without boxing each value in Python.
use crate::buffers::{mask_bytes, read, write};
use pyo3::buffer::{Element, PyBuffer};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

type Source<T> = (PyBuffer<T>, Option<PyBuffer<u8>>, PyBuffer<i64>);

struct Rows<'a, T> {
    values: &'a [T],
    mask: Option<&'a [u8]>,
    indices: &'a [i64],
}

impl<'a, T: Element + Copy> Rows<'a, T> {
    fn new(source: &'a Source<T>, output: &PyBuffer<T>) -> PyResult<Self> {
        let (values, mask, indices) = source;
        let start = output.buf_ptr() as usize;
        let end = start + output.len_bytes();
        let overlaps = |ptr: usize, len| start < ptr + len && ptr < end;
        if overlaps(values.buf_ptr() as usize, values.len_bytes())
            || overlaps(indices.buf_ptr() as usize, indices.len_bytes())
            || mask
                .as_ref()
                .is_some_and(|m| overlaps(m.buf_ptr() as usize, m.len_bytes()))
        {
            return Err(PyValueError::new_err("overlapping join buffers"));
        }
        let values = read(values, "values")?;
        let indices = read(indices, "indices")?;
        let mask = mask.as_ref().map(|m| read(m, "mask")).transpose()?;
        if indices.len() != output.item_count()
            || mask.is_some_and(|m| m.len() != mask_bytes(values.len()))
        {
            return Err(PyValueError::new_err("join buffer length mismatch"));
        }
        Ok(Self {
            values,
            mask,
            indices,
        })
    }

    fn get(&self, index: i64) -> PyResult<Option<T>> {
        if index < 0 {
            return Ok(None);
        }
        let i = usize::try_from(index)
            .ok()
            .filter(|&i| i < self.values.len())
            .ok_or_else(|| PyValueError::new_err("join index out of bounds"))?;
        if self.mask.is_some_and(|m| m[i / 8] & (1 << (i % 8)) == 0) {
            return Ok(None);
        }
        Ok(Some(self.values[i]))
    }
}

fn gather<T: Element + Copy + Default>(
    left: Source<T>,
    right: Option<Source<T>>,
    mut output: PyBuffer<T>,
) -> PyResult<Option<Vec<u8>>> {
    let left = Rows::new(&left, &output)?;
    let right = right.as_ref().map(|r| Rows::new(r, &output)).transpose()?;
    let out = write(&mut output, "output")?;
    let len = out.len();
    let mut validity = None;
    for (i, slot) in out.iter_mut().enumerate() {
        // A null key is still a real row. Only a missing row selects the right.
        let source = match &right {
            Some(r) if left.indices[i] < 0 => r,
            _ => &left,
        };
        if let Some(value) = source.get(source.indices[i])? {
            *slot = value;
        } else {
            *slot = T::default();
            let bits = validity.get_or_insert_with(|| vec![0xff; mask_bytes(len)]);
            bits[i / 8] &= !(1 << (i % 8));
        }
    }
    if let Some(bits) = &mut validity {
        if len % 8 != 0 {
            bits[len / 8] &= (1 << (len % 8)) - 1;
        }
    }
    Ok(validity)
}

macro_rules! kernel {
    ($name:ident, $ty:ty) => {
        #[pyfunction]
        pub fn $name(
            left: Source<$ty>,
            right: Source<$ty>,
            output: PyBuffer<$ty>,
        ) -> PyResult<Option<Vec<u8>>> {
            gather(left, Some(right), output)
        }
    };
}
kernel!(coalesce_int64, i64);
kernel!(coalesce_int32, i32);

macro_rules! padded {
    ($name:ident, $ty:ty) => {
        #[pyfunction]
        pub fn $name(source: Source<$ty>, output: PyBuffer<$ty>) -> PyResult<Option<Vec<u8>>> {
            gather(source, None, output)
        }
    };
}
padded!(take_int64, i64);
padded!(take_int32, i32);
padded!(take_float64, f64);
padded!(take_bool, u8);
