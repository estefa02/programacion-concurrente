use common::estacion_id::EstacionId;
use std::net::SocketAddr;

/// Rol de la estación en el anillo de su zona.
#[derive(Debug, Clone)]
pub enum RolZona {
    Lider {
        seguidores: Vec<EstacionId>,
    },
    Seguidor {
        lider_id: EstacionId,
        lider_addr: SocketAddr,
    },
    /// Estado transitorio mientras circula el mensaje Election por el anillo.
    EnEleccion,
}
