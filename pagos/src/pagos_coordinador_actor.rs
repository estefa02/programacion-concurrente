use crate::estacion_client;
use crate::estado_txn::EstadoTxn;
use crate::log_actor::{EntradaLog, LogActor};
use crate::tipo_transaccion::TipoTransaccion;
use crate::transaccion::Transaccion;
use actix::{Actor, Addr, Context, Handler, Message};
use common::bici_id::BiciId;
use common::estacion_id::EstacionId;
use common::mensajes_lider::MensajeAlLider;
use common::mensajes_pagos::TransaccionResumen;
use common::mensajes_pagos::{EntradaDeEstacion, SalidaAEstacion};
use common::txn_id::TxnId;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};

/// Mensaje enviado por el servidor TCP al coordinador con el mensaje de la estación
/// y el canal de escritura de esa conexión para responderle.
pub struct MsgProcesar {
    pub entrada: EntradaDeEstacion,
    pub writer: Arc<Mutex<TcpStream>>,
}

impl Message for MsgProcesar {
    type Result = ();
}

pub struct PagosCoordinadorActor {
    pub transacciones: HashMap<TxnId, Transaccion>,
    /// Índice bici_id → txn_id de la pre-autorización activa.
    pub bicis_activas: HashMap<BiciId, TxnId>,
    /// Usado para recovery (lectura del WAL al arrancar). Se mantiene vivo el actor.
    _log: Addr<LogActor>,
    /// Handle directo al archivo de log para escrituras sincrónicas (garantía WAL).
    log_file: File,
    /// Mapa estacion_id → zona_id, construido desde la topología al arrancar.
    estacion_zona: HashMap<EstacionId, String>,
    /// Mapa estacion_id → addr TCP, usado para notificaciones cross-zona.
    estacion_addr: HashMap<EstacionId, SocketAddr>,
}

impl PagosCoordinadorActor {
    pub fn new(
        log: Addr<LogActor>,
        log_path: &str,
        estacion_zona: HashMap<EstacionId, String>,
        estacion_addr: HashMap<EstacionId, SocketAddr>,
    ) -> Self {
        let log_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_path)
            .unwrap_or_else(|e| panic!("[pagos] No se pudo abrir WAL {}: {}", log_path, e));
        Self {
            transacciones: HashMap::new(),
            bicis_activas: HashMap::new(),
            _log: log,
            log_file,
            estacion_zona,
            estacion_addr,
        }
    }

    /// Escribe una entrada al WAL y hace flush antes de retornar.
    /// Debe llamarse ANTES de enviar cualquier respuesta a la estación.
    fn escribir_log(&mut self, entrada: &EntradaLog) {
        let json = serde_json::to_string(entrada).expect("[pagos] serialización WAL falló");
        writeln!(self.log_file, "{}", json).expect("[pagos] escritura WAL falló");
        self.log_file.flush().expect("[pagos] flush WAL falló");
    }
}

/// Serializa `msg` y lo escribe en el stream de la estación (conexión existente).
fn enviar(writer: &Arc<Mutex<TcpStream>>, msg: &SalidaAEstacion) {
    match serde_json::to_string(msg) {
        Ok(json) => {
            if let Ok(mut w) = writer.lock() {
                let _ = writeln!(w, "{}", json);
            }
        }
        Err(e) => eprintln!("[pagos] Error serializando respuesta: {}", e),
    }
}

impl Actor for PagosCoordinadorActor {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Context<Self>) {
        println!("[pagos] Coordinador iniciado");
    }
}

impl Handler<MsgProcesar> for PagosCoordinadorActor {
    type Result = ();

    fn handle(&mut self, msg: MsgProcesar, _ctx: &mut Context<Self>) {
        match msg.entrada {
            EntradaDeEstacion::IniciarPreAutorizacion {
                txn_id,
                tarjeta,
                monto_seguridad,
                bici_id,
                estacion_id,
                timestamp,
            } => {
                println!(
                    "[pagos] IniciarPreAutorizacion txn={} bici={} estacion={}",
                    txn_id.0, bici_id.0, estacion_id.0
                );
                let txn = Transaccion {
                    txn_id: txn_id.clone(),
                    estado: EstadoTxn::Prepared,
                    tipo: TipoTransaccion::PreAutorizacion { monto_seguridad },
                    tarjeta,
                    monto: monto_seguridad,
                    bici_id: bici_id.clone(),
                    estacion_id: estacion_id.clone(),
                    timestamp_inicio: timestamp,
                };
                self.transacciones.insert(txn_id.clone(), txn);
                self.bicis_activas.insert(bici_id.clone(), txn_id.clone());

                self.escribir_log(&EntradaLog::Prepare {
                    txn_id: txn_id.clone(),
                    estacion_id,
                });
                enviar(&msg.writer, &SalidaAEstacion::Prepare { txn_id, bici_id });
            }

            EntradaDeEstacion::IniciarCobro {
                txn_id,
                bici_id,
                duracion_mins,
                monto,
                estacion_id: estacion_destino,
            } => {
                println!(
                    "[pagos] IniciarCobro txn={} bici={} monto={:.2} destino={}",
                    txn_id.0, bici_id.0, monto, estacion_destino.0
                );
                if let Some(txn) = self.transacciones.get_mut(&txn_id) {
                    // Reutiliza la transacción de pre-autorización para el cobro real.
                    // Guarda la estación destino para detectar cross-zona en Finished.
                    txn.tipo = TipoTransaccion::Cobro {
                        duracion_mins,
                        estacion_destino: estacion_destino.clone(),
                    };
                    txn.monto = monto;
                    txn.estado = EstadoTxn::Prepared;

                    self.escribir_log(&EntradaLog::Prepare {
                        txn_id: txn_id.clone(),
                        estacion_id: estacion_destino.clone(),
                    });
                    enviar(&msg.writer, &SalidaAEstacion::Prepare { txn_id, bici_id });
                } else {
                    eprintln!("[pagos] IniciarCobro: txn desconocida {}", txn_id.0);
                    enviar(&msg.writer, &SalidaAEstacion::Abort { txn_id });
                }
            }

            EntradaDeEstacion::ConsultarTransaccion { bici_id } => {
                println!("[pagos] ConsultarTransaccion bici={}", bici_id.0);
                let respuesta = match self.bicis_activas.get(&bici_id) {
                    None => SalidaAEstacion::RespuestaConsulta {
                        txn_id: None,
                        timestamp_inicio: None,
                        estacion_origen: None,
                    },
                    Some(txn_id) => match self.transacciones.get(txn_id) {
                        None => SalidaAEstacion::RespuestaConsulta {
                            txn_id: None,
                            timestamp_inicio: None,
                            estacion_origen: None,
                        },
                        Some(txn) => SalidaAEstacion::RespuestaConsulta {
                            txn_id: Some(txn.txn_id.clone()),
                            timestamp_inicio: Some(txn.timestamp_inicio),
                            estacion_origen: Some(txn.estacion_id.clone()),
                        },
                    },
                };
                enviar(&msg.writer, &respuesta);
            }

            EntradaDeEstacion::ConsultarTransaccionesActivas { zona_id } => {
                println!("[pagos] ConsultarTransaccionesActivas zona={}", zona_id);
                let transacciones: Vec<TransaccionResumen> = self
                    .transacciones
                    .values()
                    .filter(|t| {
                        // Bici en viaje = pre-auth completada (Finalizada) pero aún en bicis_activas
                        // (el cobro todavía no ocurrió). Excluimos solo Aborted.
                        matches!(t.tipo, TipoTransaccion::PreAutorizacion { .. })
                            && !matches!(t.estado, EstadoTxn::Aborted)
                            && self.bicis_activas.contains_key(&t.bici_id)
                            && self
                                .estacion_zona
                                .get(&t.estacion_id)
                                .map(|z| z == &zona_id)
                                .unwrap_or(false)
                    })
                    .map(|t| TransaccionResumen {
                        txn_id: t.txn_id.clone(),
                        bici_id: t.bici_id.clone(),
                        estacion_id: t.estacion_id.clone(),
                        timestamp_inicio: t.timestamp_inicio,
                    })
                    .collect();
                enviar(
                    &msg.writer,
                    &SalidaAEstacion::RespuestaTransaccionesActivas { transacciones },
                );
            }

            EntradaDeEstacion::CobrarPorRobo { txn_id } => {
                println!("[pagos] CobrarPorRobo txn={}", txn_id.0);
                if let Some(txn) = self.transacciones.get_mut(&txn_id) {
                    txn.tipo = TipoTransaccion::CobrarPorRobo;
                    txn.estado = EstadoTxn::Committed;
                    let monto = txn.monto;
                    let bici_id = txn.bici_id.clone();
                    self.bicis_activas.remove(&bici_id);

                    self.escribir_log(&EntradaLog::Commit {
                        txn_id: txn_id.clone(),
                        monto,
                    });
                    println!(
                        "[pagos] Robo confirmado: txn={} bici={} monto={:.2}",
                        txn_id.0, bici_id.0, monto
                    );
                    enviar(&msg.writer, &SalidaAEstacion::Commit { txn_id, monto });
                } else {
                    eprintln!("[pagos] CobrarPorRobo: txn desconocida {}", txn_id.0);
                }
            }

            EntradaDeEstacion::Ready { txn_id } => {
                println!("[pagos] Ready txn={}", txn_id.0);
                if let Some(txn) = self.transacciones.get_mut(&txn_id) {
                    txn.estado = EstadoTxn::Committed;
                    let monto = txn.monto;

                    self.escribir_log(&EntradaLog::Commit {
                        txn_id: txn_id.clone(),
                        monto,
                    });
                    enviar(&msg.writer, &SalidaAEstacion::Commit { txn_id, monto });
                } else {
                    eprintln!("[pagos] Ready: txn desconocida {}", txn_id.0);
                }
            }

            EntradaDeEstacion::NotReady { txn_id } => {
                println!("[pagos] NotReady txn={}", txn_id.0);
                // Extraemos lo que necesitamos antes de liberar el borrow mutable.
                let info = self.transacciones.get_mut(&txn_id).map(|txn| {
                    let bici_id = txn.bici_id.clone();
                    let is_pre_auth = matches!(txn.tipo, TipoTransaccion::PreAutorizacion { .. });
                    txn.estado = EstadoTxn::Aborted;
                    (bici_id, is_pre_auth)
                });

                if let Some((bici_id, is_pre_auth)) = info {
                    if is_pre_auth {
                        // Pre-auth fallida: la bici nunca salió → limpiar índice.
                        self.bicis_activas.remove(&bici_id);
                    }
                    // Si era un Cobro fallido la bici sigue en viaje; la estación lo
                    // encolará en cola_offline y reintentará.
                    self.escribir_log(&EntradaLog::Abort {
                        txn_id: txn_id.clone(),
                    });
                    enviar(&msg.writer, &SalidaAEstacion::Abort { txn_id });
                } else {
                    eprintln!("[pagos] NotReady: txn desconocida {}", txn_id.0);
                }
            }

            EntradaDeEstacion::Finished { txn_id } => {
                println!("[pagos] Finished txn={}", txn_id.0);
                let info = self.transacciones.get_mut(&txn_id).map(|txn| {
                    let bici_id = txn.bici_id.clone();
                    let tipo = txn.tipo.clone();
                    let estacion_origen = txn.estacion_id.clone();
                    txn.estado = EstadoTxn::Finalizada;
                    (bici_id, tipo, estacion_origen)
                });

                if let Some((bici_id, tipo, estacion_origen)) = info {
                    let txn_id_cloned = txn_id.clone();
                    self.escribir_log(&EntradaLog::Finished { txn_id });
                    match tipo {
                        TipoTransaccion::Cobro {
                            estacion_destino, ..
                        } => {
                            self.bicis_activas.remove(&bici_id);
                            if estacion_origen != estacion_destino {
                                // Devolución cross-zona: notificar a la estación origen para que
                                // ella reenvíe BiciDevuelta a su líder y lo elimine de bicis_en_viaje.
                                println!(
                                    "[pagos] Cross-zona: notificando BiciDevueltaEnOtraZona a estacion {}",
                                    estacion_origen.0
                                );
                                if let Some(&addr) = self.estacion_addr.get(&estacion_origen) {
                                    estacion_client::enviar_a_estacion(
                                        addr,
                                        &MensajeAlLider::BiciDevueltaEnOtraZona {
                                            bici_id,
                                            txn_id: txn_id_cloned,
                                            estacion_destino,
                                        },
                                    );
                                } else {
                                    eprintln!(
                                        "[pagos] Dirección desconocida para estacion {}",
                                        estacion_origen.0
                                    );
                                }
                            }
                        }
                        TipoTransaccion::CobrarPorRobo => {
                            self.bicis_activas.remove(&bici_id);
                        }
                        TipoTransaccion::PreAutorizacion { .. } => {
                            // Pre-auth finalizada: la bici salió pero sigue en bicis_activas
                            // hasta que se complete el Cobro al devolver.
                        }
                    }
                } else {
                    eprintln!("[pagos] Finished: txn desconocida");
                }
            }
        }
    }
}
