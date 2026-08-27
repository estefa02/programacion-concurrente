use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};

use actix::Addr;

use common::mensajes_lider::{MensajeAlLider, MensajeDelLider};
use common::mensajes_pagos::{EntradaDeEstacion, SalidaAEstacion};
use common::mensajes_ring::MensajeRing;
use common::mensajes_usuario::{MensajeAUsuario, MensajeDeUsuario};

use crate::estacion_actor::EstacionActor;
use crate::messages::{
    MsgAbort, MsgCommit, MsgConsultaDisponibilidad, MsgDevolverBici, MsgLlegaUsuario,
};
use crate::messages_ring::{
    MsgActualizacionLocal, MsgActualizacionZona, MsgBiciDevuelta, MsgBiciSalio, MsgCoordinator,
    MsgElection, MsgHeartbeat,
};

pub struct TcpServer {
    addr: SocketAddr,
    actor: Addr<EstacionActor>,
}

impl TcpServer {
    pub fn new(addr: SocketAddr, actor: Addr<EstacionActor>) -> Self {
        Self { addr, actor }
    }

    /// Escucha conexiones entrantes indefinidamente; cada una en su propio thread.
    pub fn run(&self) {
        let listener = TcpListener::bind(self.addr)
            .unwrap_or_else(|e| panic!("[tcp] No se pudo bindear {}: {}", self.addr, e));

        println!("[tcp] Escuchando en {}", self.addr);

        for stream in listener.incoming() {
            match stream {
                Ok(s) => {
                    let actor = self.actor.clone();
                    std::thread::spawn(move || {
                        if let Err(e) = handle_connection(s, actor) {
                            eprintln!("[tcp] Error en conexión: {}", e);
                        }
                    });
                }
                Err(e) => eprintln!("[tcp] Error aceptando conexión: {}", e),
            }
        }
    }
}

/// Despacha un `MensajeRing` al actor (fire-and-forget, sin respuesta al remitente).
fn handle_ring_message(msg: MensajeRing, actor: &Addr<EstacionActor>) {
    match msg {
        MensajeRing::Election { candidatos } => {
            let _ = futures::executor::block_on(actor.send(MsgElection { candidatos }));
        }
        MensajeRing::Coordinator { lider_id, anillo } => {
            let _ = futures::executor::block_on(actor.send(MsgCoordinator { lider_id, anillo }));
        }
        MensajeRing::Heartbeat { lider_id } => {
            let _ = futures::executor::block_on(actor.send(MsgHeartbeat { lider_id }));
        }
    }
}

/// Despacha un mensaje de Pagos al actor. Para `Commit`, responde `Finished` en la misma conexión.
fn handle_pagos_message(msg: SalidaAEstacion, writer: &mut TcpStream, actor: &Addr<EstacionActor>) {
    match msg {
        SalidaAEstacion::Commit { txn_id, monto } => {
            let _ = futures::executor::block_on(actor.send(MsgCommit {
                txn_id: txn_id.clone(),
                monto,
            }));
            let finished = EntradaDeEstacion::Finished { txn_id };
            if let Ok(json) = serde_json::to_string(&finished) {
                let _ = writeln!(writer, "{json}");
            }
        }
        SalidaAEstacion::Abort { txn_id } => {
            let _ = futures::executor::block_on(actor.send(MsgAbort { txn_id }));
        }
        _ => {}
    }
}

/// Despacha un `MensajeAlLider` al actor (fire-and-forget, sin respuesta al remitente).
fn handle_lider_message(msg: MensajeAlLider, actor: &Addr<EstacionActor>) {
    match msg {
        MensajeAlLider::ActualizacionLocal {
            estacion_id,
            resumen,
        } => {
            let _ = futures::executor::block_on(actor.send(MsgActualizacionLocal {
                estacion_id,
                resumen,
            }));
        }
        MensajeAlLider::BiciSalio {
            bici_id,
            usuario_id,
            txn_id,
            timestamp,
            estacion_id,
        } => {
            let _ = futures::executor::block_on(actor.send(MsgBiciSalio {
                bici_id,
                usuario_id,
                txn_id,
                timestamp,
                estacion_id,
            }));
        }
        MensajeAlLider::BiciDevuelta { bici_id, txn_id } => {
            let _ = futures::executor::block_on(actor.send(MsgBiciDevuelta { bici_id, txn_id }));
        }
        MensajeAlLider::BiciDevueltaEnOtraZona {
            bici_id, txn_id, ..
        } => {
            // Estación origen recibe notificación de Pagos; notificar al líder local.
            let _ = futures::executor::block_on(actor.send(MsgBiciDevuelta { bici_id, txn_id }));
        }
    }
}

/// Despacha un `MensajeDelLider` al actor (fire-and-forget, sin respuesta al remitente).
fn handle_del_lider_message(msg: MensajeDelLider, actor: &Addr<EstacionActor>) {
    match msg {
        MensajeDelLider::ActualizacionZona { vista } => {
            let _ = futures::executor::block_on(actor.send(MsgActualizacionZona { vista }));
        }
    }
}

/// Lee un mensaje JSON de la conexión, lo despacha al actor y escribe la respuesta.
/// Los mensajes Ring son fire-and-forget; los mensajes de usuario generan una respuesta.
fn handle_connection(stream: TcpStream, actor: Addr<EstacionActor>) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;
    let mut line = String::new();

    reader.read_line(&mut line)?;
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(());
    }

    // Detectar el tipo de mensaje por orden de prioridad:
    // Ring → líder/seguidor → usuario (cada uno con su propio "tipo" serde tag).
    if let Ok(ring_msg) = serde_json::from_str::<MensajeRing>(trimmed) {
        handle_ring_message(ring_msg, &actor);
        return Ok(());
    }

    if let Ok(del_lider_msg) = serde_json::from_str::<MensajeDelLider>(trimmed) {
        handle_del_lider_message(del_lider_msg, &actor);
        return Ok(());
    }

    if let Ok(lider_msg) = serde_json::from_str::<MensajeAlLider>(trimmed) {
        handle_lider_message(lider_msg, &actor);
        return Ok(());
    }

    if let Ok(pagos_msg) = serde_json::from_str::<SalidaAEstacion>(trimmed) {
        handle_pagos_message(pagos_msg, &mut writer, &actor);
        return Ok(());
    }

    let mensaje: MensajeDeUsuario = match serde_json::from_str(trimmed) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("[tcp] JSON inválido: {e} — línea: {trimmed}");
            return Ok(());
        }
    };

    // send() es async; block_on lo resuelve desde este thread de OS sin necesitar
    // un runtime propio: el future de Actix es driven por el runtime del sistema.
    let respuesta: MensajeAUsuario = match mensaje {
        MensajeDeUsuario::LlegaUsuario {
            usuario_id,
            slot_id,
            tarjeta,
        } => {
            let resultado = futures::executor::block_on(actor.send(MsgLlegaUsuario {
                usuario_id,
                slot_id,
                tarjeta,
            }));
            match resultado {
                Ok(r) => MensajeAUsuario::RespuestaAlquiler {
                    ok: r.ok,
                    bici_id: r.bici_id,
                    error: r.error,
                },
                Err(e) => MensajeAUsuario::RespuestaAlquiler {
                    ok: false,
                    bici_id: None,
                    error: Some(format!("actor no disponible: {e}")),
                },
            }
        }

        MensajeDeUsuario::DevolverBici {
            usuario_id,
            bici_id,
            slot_id,
            timestamp_salida,
        } => {
            let resultado = futures::executor::block_on(actor.send(MsgDevolverBici {
                usuario_id,
                bici_id,
                slot_id,
                timestamp_salida,
            }));
            match resultado {
                Ok(r) => MensajeAUsuario::RespuestaDevolucion {
                    ok: r.ok,
                    monto: r.monto,
                    error: r.error,
                },
                Err(e) => MensajeAUsuario::RespuestaDevolucion {
                    ok: false,
                    monto: None,
                    error: Some(format!("actor no disponible: {e}")),
                },
            }
        }

        MensajeDeUsuario::ConsultaDisponibilidad { ubicacion } => {
            let resultado =
                futures::executor::block_on(actor.send(MsgConsultaDisponibilidad { ubicacion }));
            match resultado {
                Ok(r) => MensajeAUsuario::RespuestaConsulta {
                    vista_zona: r.vista_zona,
                },
                Err(_) => MensajeAUsuario::RespuestaConsulta {
                    vista_zona: std::collections::HashMap::new(),
                },
            }
        }
    };

    let json = serde_json::to_string(&respuesta)?;
    writeln!(writer, "{json}")?;
    Ok(())
}
