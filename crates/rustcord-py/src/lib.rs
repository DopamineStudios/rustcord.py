use pyo3::prelude::*;

mod flags;

#[pyfunction]
fn version() -> PyResult<String> {
    Ok(format!("rustcord-core v{}", rustcord_core::core_version()))
}

#[pymodule]
fn _rustcord(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_class::<flags::PyBitFlags>()?;
    Ok(())
}
