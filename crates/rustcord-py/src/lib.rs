use pyo3::prelude::*;

mod flags;
mod gateway;
mod http;
mod shard;
mod state;
mod voice_gateway;

#[pyfunction]
fn version() -> PyResult<String> {
    Ok(format!("rustcord-core v{}", rustcord_core::core_version()))
}

#[pymodule]
fn _rustcord(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_class::<flags::PyBitFlags>()?;
    m.add_class::<state::PyStateStore>()?;
    m.add_class::<state::PyUser>()?;
    m.add_class::<state::PyGuild>()?;
    m.add_class::<state::PyChannel>()?;
    m.add_class::<state::PyRole>()?;
    m.add_class::<state::PyMember>()?;
    m.add_class::<state::PyMessage>()?;
    m.add_class::<http::PyHttpClient>()?;
    m.add_class::<gateway::PyGatewayClient>()?;
    m.add_class::<voice_gateway::PyVoiceGatewayClient>()?;
    m.add_class::<shard::PyIdentifyLimiter>()?;
    m.add_class::<shard::PyShardCoordinator>()?;
    m.add("GatewayHandshakeError", m.py().get_type::<gateway::GatewayHandshakeError>())?;
    Ok(())
}
