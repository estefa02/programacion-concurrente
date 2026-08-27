use actix::Message;
use common::estacion_id::EstacionId;
use common::resumen_estacion::ResumenEstacion;
use common::slot_id::SlotId;
use std::collections::HashMap;

/// Comandos que el CLI envía al UsuarioActor.
#[derive(Debug, Message)]
#[rtype(result = "RespuestaUsuario")]
pub enum ComandoUsuario {
    Consultar,
    Alquilar {
        slot_id: SlotId,
    },
    Devolver {
        estacion_id: EstacionId,
        slot_id: SlotId,
    },
    Mover {
        lat: f64,
        lon: f64,
    },
}

/// Respuestas que el UsuarioActor devuelve al CLI.
#[derive(Debug)]
pub enum RespuestaUsuario {
    RespuestaConsulta {
        vista_zona: HashMap<EstacionId, ResumenEstacion>,
    },

    RespuestaConsultaCache {
        vista_zona: HashMap<EstacionId, ResumenEstacion>,
    },

    RespuestaAlquiler {
        bici_id: String,
    },

    RespuestaDevolucion {
        monto: f64,
    },

    RespuestaMover {
        lat: f64,
        lon: f64,
    },

    Error(String),
}

/// Consulta de estado local del usuario.
#[derive(Message, Debug)]
#[rtype(result = "EstadoUsuario")]
pub struct ComandoObtenerEstado;

#[derive(Debug)]
pub struct EstadoUsuario {
    pub ubicacion: (f64, f64),
    pub bici_en_uso: Option<String>,
}
