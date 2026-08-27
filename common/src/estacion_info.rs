use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

use crate::estacion_id::EstacionId;

/// Información de una estación en el anillo de zona, leída del JSON de configuración.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstacionInfo {
    pub id: EstacionId,
    pub addr: SocketAddr,
    pub ubicacion: (f64, f64),
}
