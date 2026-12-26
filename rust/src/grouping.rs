//! First-seen integer groups shared by multiple numeric reductions.
use crate::buffers::{mask_bytes, read, write};
use crate::float_sum::Sum;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::Hash;

fn validity(buffer: Option<&PyBuffer<u8>>, n: usize) -> PyResult<Option<&[u8]>> {
    let mask = buffer.map(|b| read(b, "validity")).transpose()?;
    if mask.is_some_and(|m| m.len() < mask_bytes(n)) {
        return Err(PyValueError::new_err("short validity bitmap"));
    }
    Ok(mask)
}

fn valid(mask: Option<&[u8]>, i: usize) -> bool {
    mask.is_none_or(|m| m[i / 8] & (1 << (i % 8)) != 0)
}

// A coordinate is either int64 values or UTF-8 bytes with uint32 offsets.
// The optional validity bitmap applies independently to each coordinate.
type Coordinate = (
    Option<PyBuffer<i64>>,
    Option<(PyBuffer<u8>, PyBuffer<u32>)>,
    Option<PyBuffer<u8>>,
);

fn dictionary<T: Eq + Hash>(values: impl Iterator<Item = T>, mask: Option<&[u8]>) -> Vec<i64> {
    let mut codes = HashMap::new();
    values
        .enumerate()
        .map(|(i, value)| {
            if !valid(mask, i) {
                return 0;
            }
            // Reserve zero for null, including when the column contains empty strings.
            let next = codes.len() as i64 + 1;
            *codes.entry(value).or_insert(next)
        })
        .collect()
}

fn coordinate((ints, strings, mask): &Coordinate) -> PyResult<Cow<'_, [i64]>> {
    match (ints, strings) {
        (Some(values), None) => {
            let data = read(values, "key")?;
            let bits = validity(mask.as_ref(), data.len())?;
            if bits.is_none() {
                return Ok(Cow::Borrowed(data));
            }
            Ok(Cow::Owned(dictionary(data.iter().copied(), bits)))
        }
        (None, Some((bytes, offsets))) => {
            let data = read(bytes, "string data")?;
            let offsets = read(offsets, "offsets")?;
            if offsets.first() != Some(&0)
                || offsets.last().copied().map(|v| v as usize) != Some(data.len())
                || offsets.windows(2).any(|p| p[0] > p[1])
            {
                return Err(PyValueError::new_err("invalid string key offsets"));
            }
            let bits = validity(mask.as_ref(), offsets.len() - 1)?;
            let values = offsets
                .windows(2)
                .map(|p| &data[p[0] as usize..p[1] as usize]);
            Ok(Cow::Owned(dictionary(values, bits)))
        }
        _ => Err(PyValueError::new_err("expected one key representation")),
    }
}

type Totals<T> = (Vec<T>, Vec<usize>);

#[pyclass(frozen)]
pub struct IntGroups {
    ids: Vec<usize>,
    #[pyo3(get)]
    first: Vec<usize>,
}

#[pymethods]
impl IntGroups {
    #[new]
    #[pyo3(signature = (keys, mask=None))]
    fn new(keys: PyBuffer<i64>, mask: Option<PyBuffer<u8>>) -> PyResult<Self> {
        let keys = read(&keys, "keys")?;
        let bits = validity(mask.as_ref(), keys.len())?;
        Ok(Self::build(keys, bits))
    }

    #[staticmethod]
    fn composite(columns: Vec<PyBuffer<i64>>) -> PyResult<Option<Self>> {
        let data = columns
            .iter()
            .map(|c| read(c, "key"))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(crate::keys::pack([&data]).map(|[keys]| Self::build(&keys, None)))
    }

    #[staticmethod]
    fn mixed(columns: Vec<Coordinate>) -> PyResult<Option<Self>> {
        let encoded = columns
            .iter()
            .map(coordinate)
            .collect::<PyResult<Vec<_>>>()?;
        let data: Vec<&[i64]> = encoded.iter().map(|c| c.as_ref()).collect();
        Ok(crate::keys::pack([&data]).map(|[keys]| Self::build(&keys, None)))
    }

    /// Export per-row group IDs into the same native int64 format as join gathers.
    fn write_ids(&self, mut output: PyBuffer<i64>) -> PyResult<()> {
        let out = write(&mut output, "group ids")?;
        if out.len() != self.ids.len() {
            return Err(PyValueError::new_err("group id output length mismatch"));
        }
        // Each id is bounded by the length of the input Python buffer.
        for (slot, &id) in out.iter_mut().zip(&self.ids) {
            *slot = id as i64;
        }
        Ok(())
    }

    fn sizes(&self) -> Vec<usize> {
        let mut sizes = vec![0; self.first.len()];
        for &id in &self.ids {
            sizes[id] += 1;
        }
        sizes
    }

    #[pyo3(signature = (values, mask=None))]
    fn integers(
        &self,
        values: PyBuffer<i64>,
        mask: Option<PyBuffer<u8>>,
    ) -> PyResult<Totals<i128>> {
        let mut sums = vec![0i128; self.first.len()];
        let counts = self.reduce(&values, mask.as_ref(), |id, x| sums[id] += i128::from(x))?;
        Ok((sums, counts))
    }

    #[pyo3(signature = (values, mask=None))]
    fn floats(
        &self,
        values: PyBuffer<f64>,
        mask: Option<PyBuffer<u8>>,
    ) -> PyResult<Option<Totals<f64>>> {
        let mut sums = vec![Sum::default(); self.first.len()];
        let counts = self.reduce(&values, mask.as_ref(), |id, x| sums[id].add(x))?;
        let totals: Option<Vec<_>> = sums.into_iter().map(Sum::total).collect();
        Ok(totals.map(|v| (v, counts)))
    }
}

impl IntGroups {
    fn reduce<T: pyo3::buffer::Element + Copy>(
        &self,
        values: &PyBuffer<T>,
        mask: Option<&PyBuffer<u8>>,
        mut add: impl FnMut(usize, T),
    ) -> PyResult<Vec<usize>> {
        let data = read(values, "values")?;
        if data.len() != self.ids.len() {
            return Err(PyValueError::new_err("group and value lengths differ"));
        }
        let bits = validity(mask, data.len())?;
        let mut counts = vec![0; self.first.len()];
        for (i, (&id, &x)) in self.ids.iter().zip(data).enumerate() {
            if valid(bits, i) {
                counts[id] += 1;
                add(id, x);
            }
        }
        Ok(counts)
    }
}

impl IntGroups {
    fn build(keys: &[i64], bits: Option<&[u8]>) -> Self {
        let mut ids = Vec::with_capacity(keys.len());
        let mut first = Vec::new();
        // Small nonnegative ids are common. Bound the direct lookup table
        // independently of key magnitude and hash everything else.
        let mut direct = Vec::new();
        let limit = keys.len().min(65536);
        let mut sparse = HashMap::new();
        let mut null = usize::MAX;
        for (i, &key) in keys.iter().enumerate() {
            let slot = if !valid(bits, i) {
                &mut null
            } else if (key as u64) < limit as u64 {
                let index = key as usize;
                if index >= direct.len() {
                    direct.resize((index + 1).next_power_of_two(), usize::MAX);
                }
                &mut direct[index]
            } else {
                sparse.entry(key).or_insert(usize::MAX)
            };
            if *slot == usize::MAX {
                *slot = first.len();
                first.push(i);
            }
            ids.push(*slot);
        }
        Self { ids, first }
    }
}
