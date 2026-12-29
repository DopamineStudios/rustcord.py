use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::PyBool;
use rustcord_core::flags::BitFlags;

/// Rust-backed base storage for `rustcord.flags.BaseFlags` and `Permissions`.
///
/// Uses a fast 128-bit Rust `BitFlags` for `0..=u128::MAX` and falls back to an
/// arbitrary-precision Python `int` for negative or `>= 2^128` values.
#[pyclass(subclass, module = "rustcord._rustcord", name = "PyBitFlags")]
#[derive(Debug)]
pub struct PyBitFlags {
    inner: BitFlags,
    big_value: Option<Py<PyAny>>,
}

#[pymethods]
impl PyBitFlags {
    #[new]
    #[pyo3(signature = (value = None))]
    fn new(py: Python<'_>, value: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        let Some(value) = value else {
            return Ok(Self {
                inner: BitFlags::EMPTY,
                big_value: None,
            });
        };
        if let Ok(v) = value.extract::<u128>() {
            Ok(Self {
                inner: BitFlags::new(v),
                big_value: None,
            })
        } else {
            // Validate integer conversion via Python `int.__index__`
            let int_val = py.import("builtins")?.getattr("int")?.call1((value,))?;
            Ok(Self {
                inner: BitFlags::EMPTY,
                big_value: Some(int_val.unbind()),
            })
        }
    }

    #[getter]
    fn value(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if let Some(ref big) = self.big_value {
            Ok(big.clone_ref(py))
        } else {
            Ok(self.inner.bits().into_pyobject(py)?.into_any().unbind())
        }
    }

    #[setter]
    fn set_value(&mut self, py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<()> {
        if let Ok(v) = value.extract::<u128>() {
            self.inner = BitFlags::new(v);
            self.big_value = None;
        } else {
            let int_val = py.import("builtins")?.getattr("int")?.call1((value,))?;
            self.inner = BitFlags::EMPTY;
            self.big_value = Some(int_val.unbind());
        }
        Ok(())
    }

    fn _has_flag(&self, py: Python<'_>, o: &Bound<'_, PyAny>) -> PyResult<bool> {
        if let Some(ref big) = self.big_value {
            let big_bound = big.bind(py);
            let masked = big_bound.bitand(o)?;
            masked.eq(o)
        } else if let Ok(mask) = o.extract::<u128>() {
            Ok(self.inner.has_flag(mask))
        } else {
            let cur = self.inner.bits().into_pyobject(py)?;
            let masked = cur.bitand(o)?;
            masked.eq(o)
        }
    }

    fn _set_flag(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        o: &Bound<'_, PyAny>,
        toggle: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        if !toggle.is_instance_of::<PyBool>() {
            let cls_name = slf.get_type().name()?;
            return Err(PyTypeError::new_err(format!(
                "Value to set for {cls_name} must be a bool."
            )));
        }
        let flag = toggle.is_truthy()?;
        let mut this = slf.borrow_mut();
        if this.big_value.is_none() {
            if let Ok(mask) = o.extract::<u128>() {
                this.inner.set_flag(mask, flag);
                return Ok(());
            }
        }
        let cur = if let Some(ref big) = this.big_value {
            big.bind(py).clone()
        } else {
            this.inner.bits().into_pyobject(py)?.into_any()
        };
        let updated = if flag {
            cur.bitor(o)?
        } else {
            let inv = o.call_method0("__invert__")?;
            cur.bitand(&inv)?
        };
        if let Ok(v) = updated.extract::<u128>() {
            this.inner = BitFlags::new(v);
            this.big_value = None;
        } else {
            this.inner = BitFlags::EMPTY;
            this.big_value = Some(updated.unbind());
        }
        Ok(())
    }
}

impl PyBitFlags {
    #[inline]
    pub fn as_core(&self) -> BitFlags {
        self.inner
    }
}
