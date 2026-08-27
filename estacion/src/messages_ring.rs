use actix::Message;

use common::estacion_id::EstacionId;
use common::resumen_estacion::ResumenEstacion;

/// Disparado desde `tcp_server` cuando llega un `MensajeRing::Election` por TCP.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgElection {
    pub candidatos: Vec<EstacionId>,
}

/// Disparado desde `tcp_server` cuando llega un `MensajeRing::Coordinator` por TCP.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgCoordinator {
    /// ID del nodo elegido como nuevo líder.
    pub lider_id: EstacionId,
    /// Nodos del anillo que estuvieron vivos durante la elección.
    pub anillo: Vec<EstacionId>,
}

/// Disparado internamente para iniciar una nueva elección (desde el timer de heartbeat).
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgIniciarEleccion;

/// Disparado desde `tcp_server` cuando el líder envía un `MensajeRing::Heartbeat`.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgHeartbeat {
    /// ID del líder que envió el heartbeat.
    pub lider_id: EstacionId,
}

/// Disparado por el timer de timeout cuando no se recibió heartbeat del líder a tiempo.
/// El handler verifica si realmente venció el plazo antes de iniciar elección.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgTimeoutHeartbeat;

/// Disparado por el timer del líder para enviar heartbeats a todos los seguidores.
/// El handler verifica que el nodo sigue siendo líder antes de enviar.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgEnviarHeartbeats;

/// Enviado por un seguidor al líder de zona con el resumen local actualizado.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgActualizacionLocal {
    /// Estación que envía la actualización.
    pub estacion_id: EstacionId,
    /// Resumen de disponibilidad actual de esa estación.
    pub resumen: ResumenEstacion,
}

/// Llegó una bici a la estación (recibido por el líder desde seguidores o directo).
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgBiciSalio {
    pub bici_id: common::bici_id::BiciId,
    pub usuario_id: common::usuario_id::UsuarioId,
    pub txn_id: common::txn_id::TxnId,
    pub timestamp: std::time::SystemTime,
    pub estacion_id: common::estacion_id::EstacionId,
}

/// Una bici fue devuelta en esta zona (recibido por el líder).
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgBiciDevuelta {
    pub bici_id: common::bici_id::BiciId,
    pub txn_id: common::txn_id::TxnId,
}

/// Timer que revisa `bicis_en_viaje` para detectar robos (solo líder).
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgTickRobo;

/// El líder propagó su vista de zona; el seguidor actualiza su copia local.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgActualizacionZona {
    pub vista: std::collections::HashMap<EstacionId, ResumenEstacion>,
}

/// Timer periódico para reintentar la cola de operaciones offline.
#[derive(Message)]
#[rtype(result = "()")]
pub struct MsgDrenaColaOffline;
