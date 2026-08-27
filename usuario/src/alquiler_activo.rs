use common::bici_id::BiciId;
use common::estacion_id::EstacionId;
use serde::{Deserialize, Serialize};
use std::time::SystemTime;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlquilerActivo {
    pub bici_id: BiciId,
    pub timestamp_inicio: SystemTime,
    pub estacion_origen: EstacionId,
}
