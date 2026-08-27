use actix::Message;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::SystemTime;

use crate::bici_id::BiciId;
use crate::estacion_id::EstacionId;
use crate::resumen_estacion::ResumenEstacion;
use crate::slot_id::SlotId;
use crate::tarjeta::Tarjeta;
use crate::usuario_id::UsuarioId;

/// Mensajes que el usuario envía a la estación.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub enum MensajeDeUsuario {
    LlegaUsuario {
        usuario_id: UsuarioId,
        slot_id: SlotId,
        tarjeta: Tarjeta,
    },
    DevolverBici {
        usuario_id: UsuarioId,
        bici_id: BiciId,
        slot_id: SlotId,
        timestamp_salida: SystemTime,
    },
    ConsultaDisponibilidad {
        ubicacion: (f64, f64),
    },
}

/// Mensajes que la estación envía al usuario como respuesta.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[rtype(result = "()")]
#[serde(tag = "tipo")]
pub enum MensajeAUsuario {
    RespuestaAlquiler {
        ok: bool,
        bici_id: Option<BiciId>,
        error: Option<String>,
    },
    RespuestaDevolucion {
        ok: bool,
        monto: Option<f64>,
        error: Option<String>,
    },
    RespuestaConsulta {
        vista_zona: HashMap<EstacionId, ResumenEstacion>,
    },
}
