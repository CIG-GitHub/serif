//! Integer-only fast paths. Any ambiguity returns control to Python.
use crate::buffers::write;
use pyo3::buffer::PyBuffer;
use pyo3::prelude::*;
use pyo3::types::PyList;

fn integer(text: &str) -> Option<i64> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    if digits.len() > 1 && digits.starts_with('0') {
        return None;
    }
    text.parse().ok()
}

/// Speculate only on a full column of unambiguous, signed decimal integers.
/// Keep the original strings intact so a late identifier, a blank or an
/// out-of-range integer can restart inference without losing any spelling.
#[pyfunction]
pub fn pack_csv_int64(values: &Bound<'_, PyList>, mut output: PyBuffer<i64>) -> PyResult<bool> {
    let out = write(&mut output, "output")?;
    if values.len() != out.len() {
        return Ok(false);
    }
    for (slot, value) in out.iter_mut().zip(values.iter()) {
        let Ok(text) = value.extract::<&str>() else {
            return Ok(false);
        };
        let Some(number) = integer(text) else {
            return Ok(false);
        };
        *slot = number;
    }
    Ok(true)
}

/// Complete, unquoted comma-separated records only. Return column buffers
/// in native byte order for array('q'). Never emit a partial block.
#[pyfunction]
pub fn csv_integer_block(text: &str, width: usize) -> Option<Vec<Vec<u8>>> {
    if width == 0 || width > 256 || text.is_empty() {
        return None;
    }
    let mut columns = vec![Vec::new(); width];
    for row in text.lines() {
        let mut fields = row.split(',');
        for column in &mut columns {
            let number = integer(fields.next()?)?;
            column.extend_from_slice(&number.to_ne_bytes());
        }
        if fields.next().is_some() {
            return None;
        }
    }
    Some(columns)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_integer_spelling() {
        assert_eq!(integer("-9223372036854775808"), Some(i64::MIN));
        assert_eq!(integer("+9223372036854775807"), Some(i64::MAX));
        assert_eq!(integer("-0"), Some(0));
        for field in [
            "",
            "00",
            "-01",
            "+01",
            "1_2",
            "١",
            " 1",
            "1e2",
            "9223372036854775808",
        ] {
            assert_eq!(integer(field), None, "{field:?}");
        }
    }

    #[test]
    fn whole_records_or_decline() {
        let columns = csv_integer_block("1,+2\r\n3,-4", 2).unwrap();
        assert_eq!(
            columns[0],
            [1_i64.to_ne_bytes(), 3_i64.to_ne_bytes()].concat()
        );
        assert_eq!(
            columns[1],
            [2_i64.to_ne_bytes(), (-4_i64).to_ne_bytes()].concat()
        );
        for row in [
            "\n", "3", "3,", "3,4,", "3,4,5", "3,04", "3,\"4\"", "3,4\r5,6",
        ] {
            assert!(csv_integer_block(&format!("1,2\n{row}"), 2).is_none());
        }
    }
}
