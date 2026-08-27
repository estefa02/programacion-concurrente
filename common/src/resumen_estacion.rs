use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumenEstacion {
    pub bicis_disponibles: u32,
    pub slots_libres: u32,
}
