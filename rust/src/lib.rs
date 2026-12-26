//! Serif's optional compiled kernels.
//!
//! Python defines every operation's meaning; these kernels only make some of
//! them faster. Each entry point reads Serif's own storage buffers directly
//! (array('q') values, Arrow-layout validity bitmaps) and either writes an
//! exact result or reports that it declines, so the caller can fall back to
//! the next backend and, ultimately, to pure Python.

use pyo3::prelude::*;

mod buffers;
mod construction;
mod csv;
mod filter;
mod float_sum;
mod gather;
mod grouping;
mod int_math;
mod int_sum;
mod join;
mod keys;
mod sort;
mod strings;

#[pymodule]
fn _rust(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(strings::string_boundary, m)?)?;
    m.add_function(wrap_pyfunction!(strings::string_split, m)?)?;
    m.add_function(wrap_pyfunction!(construction::pack_int64, m)?)?;
    m.add_function(wrap_pyfunction!(csv::pack_csv_int64, m)?)?;
    m.add_function(wrap_pyfunction!(csv::csv_integer_block, m)?)?;
    m.add_function(wrap_pyfunction!(construction::pack_float64, m)?)?;
    m.add_function(wrap_pyfunction!(int_math::int_binary, m)?)?;
    m.add_function(wrap_pyfunction!(join::join_probe_composite, m)?)?;
    m.add_function(wrap_pyfunction!(join::join_probe_int64, m)?)?;
    m.add_function(wrap_pyfunction!(join::join_probe_int32, m)?)?;
    m.add("SORT_UINT16", sort::UINT16)?;
    m.add("SORT_UINT32", sort::UINT32)?;
    m.add_function(wrap_pyfunction!(sort::argsort, m)?)?;
    m.add_function(wrap_pyfunction!(float_sum::float_sum, m)?)?;
    m.add_function(wrap_pyfunction!(int_sum::int_sum, m)?)?;
    m.add_function(wrap_pyfunction!(filter::filter_int64, m)?)?;
    m.add_function(wrap_pyfunction!(filter::filter_float64, m)?)?;
    m.add_function(wrap_pyfunction!(int_sum::masked_int_sum, m)?)?;
    m.add_function(wrap_pyfunction!(gather::coalesce_int64, m)?)?;
    m.add_function(wrap_pyfunction!(gather::coalesce_int32, m)?)?;
    m.add_function(wrap_pyfunction!(gather::take_int64, m)?)?;
    m.add_function(wrap_pyfunction!(gather::take_int32, m)?)?;
    m.add_function(wrap_pyfunction!(gather::take_float64, m)?)?;
    m.add_function(wrap_pyfunction!(gather::take_bool, m)?)?;
    m.add_class::<grouping::IntGroups>()?;
    Ok(())
}
