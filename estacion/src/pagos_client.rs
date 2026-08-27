//! Cliente TCP hacia el proceso Pagos.
//!
//! Implementa los flujos 2PC completos (pre-autorización y cobro) que la estación
//! ejecuta como participante del protocolo. Cada operación abre su propia conexión
//! TCP, realiza el intercambio completo y la cierra al terminar.

use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, SystemTime};

use common::bici_id::BiciId;
use common::estacion_id::EstacionId;
use common::mensajes_pagos::{EntradaDeEstacion, SalidaAEstacion};
use common::tarjeta::Tarjeta;
use common::txn_id::TxnId;

use crate::log_2pc::{self, EntradaLog};

/// Tarifa en pesos por minuto de viaje.
const TARIFA_POR_MINUTO: f64 = 10.0;

/// Genera un `TxnId` único a partir del ID de la estación y el timestamp Unix actual.
pub fn generar_txn_id(estacion_id: &EstacionId) -> TxnId {
    let ts = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    TxnId(format!("TXN-{}-{}", estacion_id.0, ts))
}

/// Conexión TCP a Pagos con lector y escritor separados para poder usarlos en secuencia.
struct Conexion {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Conexion {
    fn nueva(addr: SocketAddr, timeout_secs: u64) -> Result<Self, String> {
        let stream = TcpStream::connect(addr).map_err(|_| "pagos_no_disponible".to_string())?;
        stream
            .set_read_timeout(Some(Duration::from_secs(timeout_secs)))
            .map_err(|_| "pagos_no_disponible".to_string())?;
        let reader = BufReader::new(
            stream
                .try_clone()
                .map_err(|_| "pagos_no_disponible".to_string())?,
        );
        Ok(Self {
            writer: stream,
            reader,
        })
    }

    fn enviar(&mut self, msg: &EntradaDeEstacion) -> Result<(), String> {
        let json = serde_json::to_string(msg).map_err(|e| e.to_string())?;
        writeln!(self.writer, "{json}").map_err(|_| "pagos_no_disponible".to_string())
    }

    fn recibir(&mut self) -> Result<SalidaAEstacion, String> {
        let mut line = String::new();
        self.reader
            .read_line(&mut line)
            .map_err(|_| "pagos_no_disponible".to_string())?;
        serde_json::from_str(line.trim()).map_err(|e| e.to_string())
    }
}

/// Envía un único mensaje a Pagos y retorna la respuesta.
pub fn enviar_a_pagos(
    addr: SocketAddr,
    mensaje: &EntradaDeEstacion,
    timeout_secs: u64,
) -> Result<SalidaAEstacion, String> {
    let mut conn = Conexion::nueva(addr, timeout_secs)?;
    conn.enviar(mensaje)?;
    conn.recibir()
}

/// Ejecuta el flujo 2PC completo para un alquiler (pre-autorización).
///
/// Secuencia: `IniciarPreAutorizacion` → `Prepare` → `Ready` → `Commit` / `Abort`.
/// Escribe PREPARE y READY al log WAL antes de enviar Ready (crash-safe).
/// Retorna `Ok(monto_seguridad)` si Pagos confirma.
pub fn flujo_2pc_alquiler(
    addr: SocketAddr,
    txn_id: TxnId,
    bici_id: BiciId,
    tarjeta: Tarjeta,
    estacion_id: EstacionId,
    monto_seguridad: f64,
    timeout_secs: u64,
) -> Result<f64, String> {
    let mut conn = Conexion::nueva(addr, timeout_secs)?;

    conn.enviar(&EntradaDeEstacion::IniciarPreAutorizacion {
        txn_id: txn_id.clone(),
        tarjeta,
        monto_seguridad,
        bici_id: bici_id.clone(),
        estacion_id: estacion_id.clone(),
        timestamp: SystemTime::now(),
    })?;

    let prepare_txn = match conn.recibir()? {
        SalidaAEstacion::Prepare { txn_id, .. } => txn_id,
        otro => {
            return Err(format!(
                "protocolo inesperado tras IniciarPreAutorizacion: {otro:?}"
            ))
        }
    };

    // WAL: registrar PREPARE y READY antes de enviar (crash-safe).
    log_2pc::escribir_entrada(
        &estacion_id,
        &EntradaLog::Prepare {
            txn_id: prepare_txn.clone(),
            bici_id: bici_id.clone(),
            estacion_id: estacion_id.clone(),
        },
    );
    log_2pc::escribir_entrada(
        &estacion_id,
        &EntradaLog::Ready {
            txn_id: prepare_txn.clone(),
        },
    );

    conn.enviar(&EntradaDeEstacion::Ready {
        txn_id: prepare_txn,
    })?;

    match conn.recibir()? {
        SalidaAEstacion::Commit {
            txn_id: commit_txn,
            monto,
        } => {
            log_2pc::escribir_entrada(
                &estacion_id,
                &EntradaLog::Commit {
                    txn_id: commit_txn.clone(),
                    monto,
                },
            );
            conn.enviar(&EntradaDeEstacion::Finished { txn_id: commit_txn })?;
            Ok(monto)
        }
        SalidaAEstacion::Abort { txn_id: abort_txn } => {
            log_2pc::escribir_entrada(&estacion_id, &EntradaLog::Abort { txn_id: abort_txn });
            Err("pre-auth rechazada".to_string())
        }
        otro => Err(format!(
            "protocolo inesperado tras Ready (alquiler): {otro:?}"
        )),
    }
}

/// Ejecuta el flujo 2PC completo para una devolución (cobro real por duración del viaje).
///
/// Primero consulta a Pagos por la transacción abierta de la bici (`ConsultarTransaccion`),
/// luego ejecuta el 2PC de cobro: `IniciarCobro` → `Prepare` → `Ready` → `Commit` / `Abort`.
/// El monto se calcula como `duracion_mins * TARIFA_POR_MINUTO`.
pub fn flujo_2pc_devolucion(
    addr: SocketAddr,
    bici_id: BiciId,
    estacion_id: EstacionId,
    timeout_secs: u64,
) -> Result<(f64, TxnId), String> {
    // Consulta puntual en conexión propia: no forma parte del 2PC.
    let (txn_id, timestamp_inicio) = match enviar_a_pagos(
        addr,
        &EntradaDeEstacion::ConsultarTransaccion {
            bici_id: bici_id.clone(),
        },
        timeout_secs,
    )? {
        SalidaAEstacion::RespuestaConsulta {
            txn_id: Some(t),
            timestamp_inicio: Some(ts),
            ..
        } => (t, ts),
        SalidaAEstacion::RespuestaConsulta { txn_id: None, .. } => {
            return Err("transaccion_no_encontrada".to_string());
        }
        otro => {
            return Err(format!(
                "protocolo inesperado tras ConsultarTransaccion: {otro:?}"
            ));
        }
    };

    let duracion_secs = SystemTime::now()
        .duration_since(timestamp_inicio)
        .unwrap_or_default()
        .as_secs();
    let duracion_mins = (duracion_secs / 60) as u32;
    let monto = f64::from(duracion_mins) * TARIFA_POR_MINUTO;

    // Abrir una segunda conexión para el 2PC del cobro.
    let mut conn = Conexion::nueva(addr, timeout_secs)?;

    conn.enviar(&EntradaDeEstacion::IniciarCobro {
        txn_id: txn_id.clone(),
        bici_id: bici_id.clone(),
        duracion_mins,
        monto,
        estacion_id: estacion_id.clone(),
    })?;

    let prepare_txn = match conn.recibir()? {
        SalidaAEstacion::Prepare { txn_id, .. } => txn_id,
        SalidaAEstacion::Abort { txn_id: abort_txn } => {
            log_2pc::escribir_entrada(&estacion_id, &EntradaLog::Abort { txn_id: abort_txn });
            return Err("cobro_rechazado".to_string());
        }
        otro => {
            return Err(format!("protocolo inesperado tras IniciarCobro: {otro:?}"));
        }
    };

    // WAL: registrar PREPARE y READY antes de enviar (crash-safe).
    log_2pc::escribir_entrada(
        &estacion_id,
        &EntradaLog::Prepare {
            txn_id: prepare_txn.clone(),
            bici_id: bici_id.clone(),
            estacion_id: estacion_id.clone(),
        },
    );
    log_2pc::escribir_entrada(
        &estacion_id,
        &EntradaLog::Ready {
            txn_id: prepare_txn.clone(),
        },
    );

    conn.enviar(&EntradaDeEstacion::Ready {
        txn_id: prepare_txn,
    })?;

    match conn.recibir()? {
        SalidaAEstacion::Commit {
            txn_id: commit_txn,
            monto,
        } => {
            log_2pc::escribir_entrada(
                &estacion_id,
                &EntradaLog::Commit {
                    txn_id: commit_txn.clone(),
                    monto,
                },
            );
            conn.enviar(&EntradaDeEstacion::Finished { txn_id: commit_txn })?;
            Ok((monto, txn_id))
        }
        SalidaAEstacion::Abort { txn_id: abort_txn } => {
            log_2pc::escribir_entrada(&estacion_id, &EntradaLog::Abort { txn_id: abort_txn });
            Err("cobro_rechazado".to_string())
        }
        otro => Err(format!(
            "protocolo inesperado tras Ready (devolución): {otro:?}"
        )),
    }
}

/// Ejecuta el flujo de cobro por robo: `CobrarPorRobo` → `Commit` → `Finished`.
pub fn flujo_cobrar_por_robo(
    addr: SocketAddr,
    txn_id: TxnId,
    timeout_secs: u64,
) -> Result<(), String> {
    let mut conn = Conexion::nueva(addr, timeout_secs)?;
    conn.enviar(&EntradaDeEstacion::CobrarPorRobo { txn_id })?;
    let commit_txn = match conn.recibir()? {
        SalidaAEstacion::Commit { txn_id: t, .. } => t,
        SalidaAEstacion::Abort { .. } => return Err("cobro_por_robo_rechazado".to_string()),
        otro => return Err(format!("protocolo inesperado tras CobrarPorRobo: {otro:?}")),
    };
    conn.enviar(&EntradaDeEstacion::Finished { txn_id: commit_txn })?;
    Ok(())
}
