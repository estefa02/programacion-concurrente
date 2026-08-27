use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

use crate::estacion_id::EstacionId;

pub fn cargar_config(path: &str) -> Result<Config, Box<dyn std::error::Error>> {
    let contenido = std::fs::read_to_string(path)?;
    Ok(serde_json::from_str(&contenido)?)
}

/// Configuración global leída desde config/topologia.json.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub pagos: ConfigPagos,
    /// Monto fijo congelado en la tarjeta al alquilar (en pesos).
    pub monto_seguridad: f64,
    pub timeout_heartbeat_secs: u64,
    /// Horas sin devolución antes de marcar la bici como sospechosa (sin cobrar).
    pub timeout_alerta_horas: u64,
    /// Horas sin devolución antes de confirmar robo y cobrar monto_seguridad.
    pub timeout_robo_horas: u64,
    /// Intervalo del timer de detección de robo en el líder.
    pub tick_robo_mins: u64,
    /// Segundos máximos esperando respuesta de Pagos antes de abortar el 2PC.
    pub timeout_2pc_secs: u64,
    /// Zonas con sus estaciones ordenadas para el anillo.
    pub zonas: Vec<ConfigZona>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigPagos {
    pub addr: SocketAddr,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigZona {
    pub zona_id: String,
    pub estaciones: Vec<ConfigEstacion>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigEstacion {
    pub id: EstacionId,
    pub addr: SocketAddr,
    pub ubicacion: (f64, f64),
    pub slots: u32,
}
