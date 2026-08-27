use std::collections::HashMap;
use std::fs;
use std::path::Path;

use common::bici_en_viaje::BiciEnViaje;
use common::bici_id::BiciId;
use common::estacion_id::EstacionId;
use common::operacion_pendiente::OperacionPendiente;

fn ruta_cola_offline(estacion_id: &EstacionId) -> String {
    format!("data/estacion_{}_cola_offline.json", estacion_id.0)
}

fn ruta_bicis_en_viaje(estacion_id: &EstacionId) -> String {
    format!("data/estacion_{}_bicis_en_viaje.json", estacion_id.0)
}

pub(crate) fn asegurar_dir(ruta: &str) {
    if let Some(parent) = Path::new(ruta).parent() {
        let _ = fs::create_dir_all(parent);
    }
}

pub fn guardar_cola_offline(estacion_id: &EstacionId, cola: &[OperacionPendiente]) {
    let ruta = ruta_cola_offline(estacion_id);
    asegurar_dir(&ruta);
    match serde_json::to_string(cola) {
        Ok(json) => {
            if let Err(e) = fs::write(&ruta, json) {
                eprintln!("[persistencia] Error guardando cola_offline: {}", e);
            }
        }
        Err(e) => eprintln!("[persistencia] Error serializando cola_offline: {}", e),
    }
}

pub fn cargar_cola_offline(estacion_id: &EstacionId) -> Vec<OperacionPendiente> {
    let ruta = ruta_cola_offline(estacion_id);
    match fs::read_to_string(&ruta) {
        Ok(json) => serde_json::from_str(&json).unwrap_or_default(),
        Err(_) => Vec::new(),
    }
}

pub fn guardar_bicis_en_viaje(estacion_id: &EstacionId, bicis: &HashMap<BiciId, BiciEnViaje>) {
    let ruta = ruta_bicis_en_viaje(estacion_id);
    asegurar_dir(&ruta);
    match serde_json::to_string(bicis) {
        Ok(json) => {
            if let Err(e) = fs::write(&ruta, json) {
                eprintln!("[persistencia] Error guardando bicis_en_viaje: {}", e);
            }
        }
        Err(e) => eprintln!("[persistencia] Error serializando bicis_en_viaje: {}", e),
    }
}

/// Carga bicis_en_viaje desde disco. Devuelve `None` si el archivo no existe.
pub fn cargar_bicis_en_viaje(estacion_id: &EstacionId) -> Option<HashMap<BiciId, BiciEnViaje>> {
    let ruta = ruta_bicis_en_viaje(estacion_id);
    let json = fs::read_to_string(&ruta).ok()?;
    serde_json::from_str(&json).ok()
}
