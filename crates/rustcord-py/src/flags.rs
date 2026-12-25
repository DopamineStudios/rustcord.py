use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::PyBool;
use rustcord_core::flags::BitFlags;

/// Rust-backed base storage for `rustcord.flags.BaseFlags` and `Permissions`.
#[pyclass(subclass, module = "rustcord._rustcord", name = "PyBitFlags")]
#[derive(Debug, Clone, Copy)]
pub struct PyBitFlags {
    inner: BitFlags,
}

#[pymethods]
impl PyBitFlags {
    #[new]
    #[pyo3(signature = (value = 0))]
    fn new(value: u128) -> Self {
        Self {
            inner: BitFlags::new(value),
        }
    }

    #[getter]
    fn value(&self) -> u128 {
        self.inner.bits()
    }

    #[setter]
    fn set_value(&mut self, value: u128) {
        self.inner = BitFlags::new(value);
    }

    fn _has_flag(&self, o: u128) -> bool {
        self.inner.has_flag(o)
    }

    fn _set_flag(slf: &Bound<'_, Self>, o: u128, toggle: &Bound<'_, PyAny>) -> PyResult<()> {
        if !toggle.is_instance_of::<PyBool>() {
            let cls_name = slf.get_type().name()?;
            return Err(PyTypeError::new_err(format!(
                "Value to set for {cls_name} must be a bool."
            )));
        }
        let flag = toggle.is_truthy()?;
        slf.borrow_mut().inner.set_flag(o, flag);
        Ok(())
    }
}

impl PyBitFlags {
    #[inline]
    pub fn as_core(&self) -> BitFlags {
        self.inner
    }
}
