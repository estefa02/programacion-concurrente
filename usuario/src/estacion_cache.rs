use common::estacion_id::EstacionId;
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::time::SystemTime;

/// Entrada de la caché local de estaciones, persistida en cache_estaciones.json.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstacionCache {
    pub estacion_id: EstacionId,
    pub addr: SocketAddr,
    pub ubicacion: (f64, f64),
    pub bicis_disponibles: u32,
    pub slots_libres: u32,
    pub ultimo_update: SystemTime,
}
