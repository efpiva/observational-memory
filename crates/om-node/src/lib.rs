//! Node-API-only binding foundation. This is not an OM runtime.
use napi_derive::napi;
// napi-derive-backend 1.0.75 omits registration constructors in test mode,
// removing reachability roots in these private modules. Production warnings stay unchanged.
#[cfg_attr(test, allow(dead_code))]
mod admission_read;
mod historical_fragment_wire;
mod historical_store_wire;
mod installed_intake_wire;
mod installed_maintenance_wire;
mod installed_stage_wire;
mod maintenance_recording_wire;
mod membership_store_wire;
#[cfg_attr(test, allow(dead_code))]
mod memory_view;
mod owner_maintenance_wire;
mod owner_memory_wire;
#[cfg_attr(test, allow(dead_code))]
mod projection_cost_wire;
mod projection_store_wire;
#[cfg_attr(test, allow(dead_code))]
mod recording_bridge;
#[cfg_attr(test, allow(dead_code))]
mod recording_wire;
#[cfg_attr(test, allow(dead_code))]
mod runtime_store;
#[cfg_attr(test, allow(dead_code))]
mod source_json;
#[cfg_attr(test, allow(dead_code))]
mod stage_candidate;
mod stage_store_wire;
#[cfg_attr(test, allow(dead_code))]
mod work_coordinator;

#[napi(object)]
pub struct BindingInfo {
    pub api_version: u32,
    pub core_version: String,
    pub store_schema_version: u32,
    pub admission_wire_version: u32,
    pub recording_wire_version: u32,
    pub json_wire_version: u32,
    pub source_wire_version: u32,
    pub stage_wire_version: u32,
    pub runtime_store_wire_version: u32,
    pub work_wire_version: u32,
    pub memory_view_wire_version: u32,
    pub historical_fragment_wire_version: u32,
}

#[napi]
pub fn get_binding_info() -> BindingInfo {
    BindingInfo {
        api_version: om_core::BINDING_API_VERSION,
        core_version: om_core::CORE_VERSION.to_owned(),
        store_schema_version: om_core::store::SCHEMA_VERSION as u32,
        admission_wire_version: 1,
        recording_wire_version: 1,
        json_wire_version: 1,
        source_wire_version: 1,
        stage_wire_version: 3,
        runtime_store_wire_version: 3,
        work_wire_version: 1,
        memory_view_wire_version: 1,
        historical_fragment_wire_version: 1,
    }
}
