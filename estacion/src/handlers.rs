use std::time::{Duration, SystemTime};

use actix::{AsyncContext, Context, Handler, MessageResult};

use common::bici_en_viaje::BiciEnViaje;
use common::estado_bici_en_viaje::EstadoBiciEnViaje;
use common::mensajes_lider::{MensajeAlLider, MensajeDelLider};
use common::mensajes_pagos::{EntradaDeEstacion, SalidaAEstacion};
use common::mensajes_ring::MensajeRing;
use common::operacion_pendiente::{OperacionPendiente, TipoOperacionPendiente};
use common::resumen_estacion::ResumenEstacion;
use common::usuario_id::UsuarioId;

use crate::estacion_actor::EstacionActor;
use crate::estado_slot::EstadoSlot;
use crate::log_2pc::{self, EntradaLog};
use crate::messages::{
    MsgAbort, MsgCommit, MsgConsultaDisponibilidad, MsgDevolverBici, MsgLlegaUsuario,
    RespuestaAlquiler, RespuestaConsulta, RespuestaDevolucion,
};
use crate::messages_ring::{
    MsgActualizacionLocal, MsgActualizacionZona, MsgBiciDevuelta, MsgBiciSalio, MsgCoordinator,
    MsgDrenaColaOffline, MsgElection, MsgEnviarHeartbeats, MsgHeartbeat, MsgIniciarEleccion,
    MsgTickRobo, MsgTimeoutHeartbeat,
};
use crate::pagos_client;
use crate::persistencia;
use crate::ring_client;
use crate::rol_zona::RolZona;

impl Handler<MsgLlegaUsuario> for EstacionActor {
    type Result = MessageResult<MsgLlegaUsuario>;

    fn handle(
        &mut self,
        msg: MsgLlegaUsuario,
        _ctx: &mut Context<Self>,
    ) -> MessageResult<MsgLlegaUsuario> {
        // Fase 1: validar y localizar el slot (solo lectura).
        let (slot_idx, bici) = {
            let pos = self.slots.iter().position(|s| s.id == msg.slot_id);
            match pos {
                None => {
                    println!(
                        "[estacion {}] Alquiler rechazado: slot {} no existe",
                        self.id.0, msg.slot_id.0
                    );
                    return MessageResult(RespuestaAlquiler {
                        ok: false,
                        bici_id: None,
                        error: Some(format!("slot {} no existe", msg.slot_id.0)),
                    });
                }
                Some(idx) => match &self.slots[idx].estado {
                    EstadoSlot::Libre => {
                        println!(
                            "[estacion {}] Alquiler rechazado: slot {} está libre (sin bici)",
                            self.id.0, msg.slot_id.0
                        );
                        return MessageResult(RespuestaAlquiler {
                            ok: false,
                            bici_id: None,
                            error: Some(format!("slot {} no tiene bici", msg.slot_id.0)),
                        });
                    }
                    EstadoSlot::Ocupado { bici_id } => (idx, bici_id.clone()),
                },
            }
        };

        // Fase 2: liberar el slot físicamente antes de hablar con Pagos.
        self.slots[slot_idx].estado = EstadoSlot::Libre;
        println!(
            "[estacion {}] Alquiler: usuario {} retira bici {} del slot {}",
            self.id.0, msg.usuario_id.0, bici.0, msg.slot_id.0
        );

        // Generar txn_id y timestamp antes del 2PC para poder notificar al líder.
        let txn_id = pagos_client::generar_txn_id(&self.id);
        let timestamp = SystemTime::now();

        // Fase 3: 2PC con Pagos.
        match pagos_client::flujo_2pc_alquiler(
            self.addr_pagos,
            txn_id.clone(),
            bici.clone(),
            msg.tarjeta.clone(),
            self.id.clone(),
            self.monto_seguridad,
            self.timeout_2pc_secs,
        ) {
            Ok(_monto) => {
                println!(
                    "[estacion {}] Pre-autorización ok para bici {}",
                    self.id.0, bici.0
                );
                let resumen = ResumenEstacion {
                    bicis_disponibles: self.bicis_disponibles(),
                    slots_libres: self.slots_libres(),
                };
                match self.rol.clone() {
                    RolZona::Lider { .. } => {
                        self.bicis_en_viaje.insert(
                            bici.clone(),
                            BiciEnViaje {
                                bici_id: bici.clone(),
                                usuario_id: msg.usuario_id.clone(),
                                txn_id,
                                estacion_origen: self.id.clone(),
                                timestamp_salida: timestamp,
                                estado: EstadoBiciEnViaje::EnViaje,
                                timeout_alerta: self.timeout_alerta,
                                timeout_robo: self.timeout_robo,
                            },
                        );
                        self.vista_zona.insert(self.id.clone(), resumen);
                        self.guardar_bicis();
                    }
                    RolZona::Seguidor { lider_addr, .. } => {
                        let _ = ring_client::enviar_al_lider(
                            lider_addr,
                            &MensajeAlLider::BiciSalio {
                                bici_id: bici.clone(),
                                usuario_id: msg.usuario_id.clone(),
                                txn_id: txn_id.clone(),
                                timestamp,
                                estacion_id: self.id.clone(),
                            },
                        );
                        let _ = ring_client::enviar_al_lider(
                            lider_addr,
                            &MensajeAlLider::ActualizacionLocal {
                                estacion_id: self.id.clone(),
                                resumen,
                            },
                        );
                    }
                    _ => {}
                }
                MessageResult(RespuestaAlquiler {
                    ok: true,
                    bici_id: Some(bici),
                    error: None,
                })
            }

            // Pagos no disponible: aceptar en modo offline, encolar pre-autorización.
            Err(ref e) if e == "pagos_no_disponible" => {
                println!(
                    "[estacion {}] Pagos offline — alquiler encolado (txn {})",
                    self.id.0, txn_id.0
                );
                self.cola_offline.push(OperacionPendiente {
                    tipo: TipoOperacionPendiente::PreAutorizacion {
                        txn_id,
                        bici_id: bici.clone(),
                        usuario_id: msg.usuario_id.clone(),
                        tarjeta: msg.tarjeta.clone(),
                        monto_seguridad: self.monto_seguridad,
                        timestamp: SystemTime::now(),
                    },
                    timestamp: SystemTime::now(),
                });
                self.guardar_cola();
                MessageResult(RespuestaAlquiler {
                    ok: true,
                    bici_id: Some(bici),
                    error: None,
                })
            }

            // Pre-autorización rechazada: revertir el slot para que la bici quede disponible.
            Err(e) => {
                self.slots[slot_idx].estado = EstadoSlot::Ocupado { bici_id: bici };
                println!("[estacion {}] Pre-autorización rechazada: {}", self.id.0, e);
                MessageResult(RespuestaAlquiler {
                    ok: false,
                    bici_id: None,
                    error: Some(e),
                })
            }
        }
    }
}

impl Handler<MsgDevolverBici> for EstacionActor {
    type Result = MessageResult<MsgDevolverBici>;

    fn handle(
        &mut self,
        msg: MsgDevolverBici,
        _ctx: &mut Context<Self>,
    ) -> MessageResult<MsgDevolverBici> {
        // Fase 1: validar y localizar el slot (solo lectura).
        let slot_idx = {
            let pos = self.slots.iter().position(|s| s.id == msg.slot_id);
            match pos {
                None => {
                    println!(
                        "[estacion {}] Devolución rechazada: slot {} no existe",
                        self.id.0, msg.slot_id.0
                    );
                    return MessageResult(RespuestaDevolucion {
                        ok: false,
                        monto: None,
                        error: Some(format!("slot {} no existe", msg.slot_id.0)),
                    });
                }
                Some(idx) => match self.slots[idx].estado {
                    EstadoSlot::Ocupado { .. } => {
                        println!(
                            "[estacion {}] Devolución rechazada: slot {} ya tiene bici",
                            self.id.0, msg.slot_id.0
                        );
                        return MessageResult(RespuestaDevolucion {
                            ok: false,
                            monto: None,
                            error: Some(format!("slot {} ya está ocupado", msg.slot_id.0)),
                        });
                    }
                    EstadoSlot::Libre => idx,
                },
            }
        };

        // Fase 2: aceptar la bici físicamente de inmediato.
        self.slots[slot_idx].estado = EstadoSlot::Ocupado {
            bici_id: msg.bici_id.clone(),
        };
        println!(
            "[estacion {}] Devolución: bici {} en slot {} (usuario {})",
            self.id.0, msg.bici_id.0, msg.slot_id.0, msg.usuario_id.0
        );

        // Fase 3: cobro real por duración del viaje mediante 2PC.
        match pagos_client::flujo_2pc_devolucion(
            self.addr_pagos,
            msg.bici_id.clone(),
            self.id.clone(),
            self.timeout_2pc_secs,
        ) {
            Ok((monto, txn_id)) => {
                println!(
                    "[estacion {}] Cobro ok para bici {}: {:.2}",
                    self.id.0, msg.bici_id.0, monto
                );
                let resumen = ResumenEstacion {
                    bicis_disponibles: self.bicis_disponibles(),
                    slots_libres: self.slots_libres(),
                };
                match self.rol.clone() {
                    RolZona::Lider { .. } => {
                        self.bicis_en_viaje.remove(&msg.bici_id);
                        self.vista_zona.insert(self.id.clone(), resumen);
                        self.guardar_bicis();
                    }
                    RolZona::Seguidor { lider_addr, .. } => {
                        let _ = ring_client::enviar_al_lider(
                            lider_addr,
                            &MensajeAlLider::BiciDevuelta {
                                bici_id: msg.bici_id.clone(),
                                txn_id,
                            },
                        );
                        let _ = ring_client::enviar_al_lider(
                            lider_addr,
                            &MensajeAlLider::ActualizacionLocal {
                                estacion_id: self.id.clone(),
                                resumen,
                            },
                        );
                    }
                    _ => {}
                }
                MessageResult(RespuestaDevolucion {
                    ok: true,
                    monto: Some(monto),
                    error: None,
                })
            }

            // Pagos no disponible: la bici ya está aceptada, encolar el cobro.
            Err(ref e) if e == "pagos_no_disponible" => {
                println!(
                    "[estacion {}] Pagos offline — devolución encolada para bici {}",
                    self.id.0, msg.bici_id.0
                );
                self.cola_offline.push(OperacionPendiente {
                    tipo: TipoOperacionPendiente::Devolucion {
                        bici_id: msg.bici_id.clone(),
                        usuario_id: msg.usuario_id.clone(),
                        timestamp_salida: msg.timestamp_salida,
                    },
                    timestamp: SystemTime::now(),
                });
                self.guardar_cola();
                MessageResult(RespuestaDevolucion {
                    ok: true,
                    monto: None,
                    error: None,
                })
            }

            // Cobro rechazado por Pagos: revertir el slot a Libre.
            Err(e) => {
                self.slots[slot_idx].estado = EstadoSlot::Libre;
                println!(
                    "[estacion {}] Cobro rechazado para bici {}: {}",
                    self.id.0, msg.bici_id.0, e
                );
                MessageResult(RespuestaDevolucion {
                    ok: false,
                    monto: None,
                    error: Some(e),
                })
            }
        }
    }
}

impl Handler<MsgConsultaDisponibilidad> for EstacionActor {
    type Result = MessageResult<MsgConsultaDisponibilidad>;

    fn handle(
        &mut self,
        msg: MsgConsultaDisponibilidad,
        _ctx: &mut Context<Self>,
    ) -> MessageResult<MsgConsultaDisponibilidad> {
        let resumen = ResumenEstacion {
            bicis_disponibles: self.bicis_disponibles(),
            slots_libres: self.slots_libres(),
        };
        println!(
            "[estacion {}] Consulta desde ({:.4}, {:.4}): {} bicis, {} slots libres",
            self.id.0,
            msg.ubicacion.0,
            msg.ubicacion.1,
            resumen.bicis_disponibles,
            resumen.slots_libres
        );
        self.vista_zona.insert(self.id.clone(), resumen);
        MessageResult(RespuestaConsulta {
            vista_zona: self.vista_zona.clone(),
        })
    }
}

impl Handler<MsgCommit> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgCommit, _ctx: &mut Context<Self>) {
        log_2pc::escribir_entrada(
            &self.id,
            &EntradaLog::Commit {
                txn_id: msg.txn_id.clone(),
                monto: msg.monto,
            },
        );
        println!(
            "[estacion {}] Commit recibido para txn {} (monto: {:.2})",
            self.id.0, msg.txn_id.0, msg.monto
        );
    }
}

impl Handler<MsgAbort> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgAbort, _ctx: &mut Context<Self>) {
        log_2pc::escribir_entrada(
            &self.id,
            &EntradaLog::Abort {
                txn_id: msg.txn_id.clone(),
            },
        );
        println!(
            "[estacion {}] Abort recibido para txn {}",
            self.id.0, msg.txn_id.0
        );
    }
}

impl Handler<MsgIniciarEleccion> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: MsgIniciarEleccion, _ctx: &mut Context<Self>) {
        self.rol = RolZona::EnEleccion;
        println!(
            "[estacion {}] Iniciando eleccion, candidatos: [{:?}]",
            self.id.0, self.id
        );
        let election = MensajeRing::Election {
            candidatos: vec![self.id.clone()],
        };
        if let Some(sucesor) = self.sucesor {
            if let Err(e) =
                ring_client::enviar_al_sucesor(sucesor, &self.anillo_zona, &self.id, &election)
            {
                eprintln!("[estacion {}] Error enviando Election: {}", self.id.0, e);
            }
        }
    }
}

impl Handler<MsgElection> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgElection, _ctx: &mut Context<Self>) {
        let mut candidatos = msg.candidatos;

        if matches!(self.rol, RolZona::EnEleccion) && candidatos.contains(&self.id) {
            // El mensaje dio la vuelta completa: elegir el mayor ID como líder.
            let lider_id = candidatos
                .iter()
                .max_by_key(|id| id.0)
                .cloned()
                .expect("candidatos no puede ser vacío en Election");
            println!(
                "[estacion {}] Election completa — líder: {:?}, anillo: {:?}",
                self.id.0, lider_id, candidatos
            );
            let coord = MensajeRing::Coordinator {
                lider_id,
                anillo: candidatos,
            };
            if let Some(sucesor) = self.sucesor {
                if let Err(e) =
                    ring_client::enviar_al_sucesor(sucesor, &self.anillo_zona, &self.id, &coord)
                {
                    eprintln!("[estacion {}] Error enviando Coordinator: {}", self.id.0, e);
                }
            }
        } else {
            if !candidatos.contains(&self.id) {
                candidatos.push(self.id.clone());
            }
            self.rol = RolZona::EnEleccion;
            println!(
                "[estacion {}] Election recibida — candidatos: {:?}",
                self.id.0, candidatos
            );
            let election = MensajeRing::Election { candidatos };
            if let Some(sucesor) = self.sucesor {
                if let Err(e) =
                    ring_client::enviar_al_sucesor(sucesor, &self.anillo_zona, &self.id, &election)
                {
                    eprintln!("[estacion {}] Error reenviando Election: {}", self.id.0, e);
                }
            }
        }
    }
}

impl Handler<MsgCoordinator> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgCoordinator, ctx: &mut Context<Self>) {
        let MsgCoordinator { lider_id, anillo } = msg;

        // Actualizar el sucesor al siguiente nodo vivo del anillo resultante.
        if let Some(pos) = anillo.iter().position(|id| *id == self.id) {
            let n = anillo.len();
            let sucesor_id = &anillo[(pos + 1) % n];
            self.sucesor = self
                .anillo_zona
                .iter()
                .find(|e| e.id == *sucesor_id)
                .map(|e| e.addr);
        }

        if self.id == lider_id {
            // El mensaje completó el anillo: soy el nuevo líder, no reenviar.
            println!("[estacion {}] Soy el nuevo líder", self.id.0);
            let seguidores: Vec<_> = anillo.into_iter().filter(|id| *id != self.id).collect();
            self.rol = RolZona::Lider { seguidores };
            self.vista_zona.insert(
                self.id.clone(),
                ResumenEstacion {
                    bicis_disponibles: self.bicis_disponibles(),
                    slots_libres: self.slots_libres(),
                },
            );

            // Intentar cargar bicis_en_viaje desde disco antes de consultar a Pagos.
            if let Some(bicis) = persistencia::cargar_bicis_en_viaje(&self.id) {
                self.bicis_en_viaje = bicis;
                println!(
                    "[estacion {}] Bicis en viaje cargadas desde disco: {}",
                    self.id.0,
                    self.bicis_en_viaje.len()
                );
            } else {
                // Fallback: reconstruir bicis_en_viaje desde Pagos.
                match pagos_client::enviar_a_pagos(
                    self.addr_pagos,
                    &EntradaDeEstacion::ConsultarTransaccionesActivas {
                        zona_id: self.zona_id.clone(),
                    },
                    self.timeout_2pc_secs,
                ) {
                    Ok(SalidaAEstacion::RespuestaTransaccionesActivas { transacciones }) => {
                        self.bicis_en_viaje.clear();
                        for t in transacciones {
                            self.bicis_en_viaje.insert(
                                t.bici_id.clone(),
                                BiciEnViaje {
                                    bici_id: t.bici_id,
                                    usuario_id: UsuarioId("desconocido".to_string()),
                                    txn_id: t.txn_id,
                                    estacion_origen: t.estacion_id,
                                    timestamp_salida: t.timestamp_inicio,
                                    estado: EstadoBiciEnViaje::EnViaje,
                                    timeout_alerta: self.timeout_alerta,
                                    timeout_robo: self.timeout_robo,
                                },
                            );
                        }
                        println!(
                            "[estacion {}] Reconstruidas {} bicis en viaje desde Pagos",
                            self.id.0,
                            self.bicis_en_viaje.len()
                        );
                    }
                    Ok(otro) => eprintln!(
                        "[estacion {}] Respuesta inesperada a ConsultarTransaccionesActivas: {:?}",
                        self.id.0, otro
                    ),
                    Err(e) => eprintln!(
                        "[estacion {}] Error consultando transacciones activas: {}",
                        self.id.0, e
                    ),
                }
            }
            ctx.notify(MsgEnviarHeartbeats);
        } else {
            let lider_addr = self
                .anillo_zona
                .iter()
                .find(|e| e.id == lider_id)
                .map(|e| e.addr)
                .expect("lider_id debe estar en anillo_zona");
            println!(
                "[estacion {}] Coordinator recibido — líder {:?}, reenviando",
                self.id.0, lider_id
            );
            self.rol = RolZona::Seguidor {
                lider_id: lider_id.clone(),
                lider_addr,
            };
            let coord = MensajeRing::Coordinator { lider_id, anillo };
            if let Some(sucesor) = self.sucesor {
                if let Err(e) =
                    ring_client::enviar_al_sucesor(sucesor, &self.anillo_zona, &self.id, &coord)
                {
                    eprintln!(
                        "[estacion {}] Error reenviando Coordinator: {}",
                        self.id.0, e
                    );
                }
            }
        }
    }
}

impl Handler<MsgEnviarHeartbeats> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: MsgEnviarHeartbeats, _ctx: &mut Context<Self>) {
        if !matches!(self.rol, RolZona::Lider { .. }) {
            return;
        }
        let heartbeat = MensajeRing::Heartbeat {
            lider_id: self.id.clone(),
        };
        for estacion in &self.anillo_zona {
            if estacion.id == self.id {
                continue;
            }
            let _ = ring_client::enviar_al_sucesor(
                estacion.addr,
                &self.anillo_zona,
                &self.id,
                &heartbeat,
            );
        }
    }
}

impl Handler<MsgHeartbeat> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgHeartbeat, _ctx: &mut Context<Self>) {
        let lider_id = match &self.rol {
            RolZona::Seguidor { lider_id, .. } => lider_id.clone(),
            _ => return,
        };
        if msg.lider_id != lider_id {
            println!(
                "[estacion {}] Advertencia: heartbeat del líder {:?} pero esperaba {:?}",
                self.id.0, msg.lider_id, lider_id
            );
            return;
        }
        self.ultimo_heartbeat = Some(std::time::Instant::now());
        println!(
            "[estacion {}] Heartbeat recibido del líder {:?}",
            self.id.0, msg.lider_id
        );
    }
}

impl Handler<MsgTimeoutHeartbeat> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: MsgTimeoutHeartbeat, ctx: &mut Context<Self>) {
        if !matches!(self.rol, RolZona::Seguidor { .. }) {
            return;
        }
        let timeout = Duration::from_secs(self.timeout_heartbeat_secs * 3);
        let vencido = match self.ultimo_heartbeat {
            None => true,
            Some(t) => t.elapsed() >= timeout,
        };
        if vencido {
            println!(
                "[estacion {}] Timeout de heartbeat — iniciando elección",
                self.id.0
            );
            ctx.notify(MsgIniciarEleccion);
        }
    }
}

impl Handler<MsgActualizacionLocal> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgActualizacionLocal, _ctx: &mut Context<Self>) {
        let seguidores = match &self.rol {
            RolZona::Lider { seguidores } => seguidores.clone(),
            _ => return,
        };
        self.vista_zona.insert(msg.estacion_id, msg.resumen);

        // Propagar la vista actualizada a cada seguidor de la zona.
        let vista = self.vista_zona.clone();
        let msg_lider = MensajeDelLider::ActualizacionZona { vista };
        for id in &seguidores {
            if let Some(info) = self.anillo_zona.iter().find(|e| e.id == *id) {
                if let Err(e) = ring_client::enviar_a_seguidor(info.addr, &msg_lider) {
                    eprintln!(
                        "[estacion {}] Error enviando ActualizacionZona a {:?}: {}",
                        self.id.0, id, e
                    );
                }
            }
        }
    }
}

impl Handler<MsgBiciSalio> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgBiciSalio, _ctx: &mut Context<Self>) {
        if !matches!(self.rol, RolZona::Lider { .. }) {
            return;
        }
        self.bicis_en_viaje.insert(
            msg.bici_id.clone(),
            BiciEnViaje {
                bici_id: msg.bici_id,
                usuario_id: msg.usuario_id,
                txn_id: msg.txn_id,
                estacion_origen: msg.estacion_id,
                timestamp_salida: msg.timestamp,
                estado: EstadoBiciEnViaje::EnViaje,
                timeout_alerta: self.timeout_alerta,
                timeout_robo: self.timeout_robo,
            },
        );
        self.guardar_bicis();
    }
}

impl Handler<MsgBiciDevuelta> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgBiciDevuelta, _ctx: &mut Context<Self>) {
        if matches!(self.rol, RolZona::Lider { .. }) {
            if self.bicis_en_viaje.remove(&msg.bici_id).is_some() {
                self.guardar_bicis();
                println!(
                    "[estacion {}] Bici {} removida de bicis_en_viaje",
                    self.id.0, msg.bici_id.0
                );
            } else {
                println!(
                    "[estacion {}] Bici {} no estaba en bicis_en_viaje (ignorado)",
                    self.id.0, msg.bici_id.0
                );
            }
        } else if let RolZona::Seguidor { lider_addr, .. } = self.rol {
            let _ = ring_client::enviar_al_lider(
                lider_addr,
                &MensajeAlLider::BiciDevuelta {
                    bici_id: msg.bici_id,
                    txn_id: msg.txn_id,
                },
            );
        }
    }
}

impl Handler<MsgTickRobo> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: MsgTickRobo, _ctx: &mut Context<Self>) {
        if !matches!(self.rol, RolZona::Lider { .. }) {
            return;
        }
        let ahora = SystemTime::now();
        let mut confirmar_robo: Vec<(common::bici_id::BiciId, common::txn_id::TxnId)> = Vec::new();

        for (bici_id, bici) in &mut self.bicis_en_viaje {
            let elapsed = ahora
                .duration_since(bici.timestamp_salida)
                .unwrap_or_default();
            match bici.estado {
                EstadoBiciEnViaje::EnViaje => {
                    if elapsed >= bici.timeout_robo {
                        bici.estado = EstadoBiciEnViaje::ConfirmadaRobada;
                        confirmar_robo.push((bici_id.clone(), bici.txn_id.clone()));
                    } else if elapsed >= bici.timeout_alerta {
                        bici.estado = EstadoBiciEnViaje::SospechosaDeRobo { desde: ahora };
                        println!(
                            "[estacion {}] Bici {} sospechosa de robo ({}s sin devolver)",
                            self.id.0,
                            bici_id.0,
                            elapsed.as_secs()
                        );
                    }
                }
                EstadoBiciEnViaje::SospechosaDeRobo { .. } => {
                    if elapsed >= bici.timeout_robo {
                        bici.estado = EstadoBiciEnViaje::ConfirmadaRobada;
                        confirmar_robo.push((bici_id.clone(), bici.txn_id.clone()));
                    }
                }
                EstadoBiciEnViaje::ConfirmadaRobada => {}
            }
        }

        for (bici_id, txn_id) in confirmar_robo {
            println!(
                "[estacion {}] Confirmando robo — bici {} txn {}",
                self.id.0, bici_id.0, txn_id.0
            );
            match pagos_client::flujo_cobrar_por_robo(
                self.addr_pagos,
                txn_id,
                self.timeout_2pc_secs,
            ) {
                Ok(()) => {
                    self.bicis_en_viaje.remove(&bici_id);
                    self.guardar_bicis();
                    println!(
                        "[estacion {}] Cobro por robo ok, bici {} eliminada",
                        self.id.0, bici_id.0
                    );
                }
                Err(e) => eprintln!(
                    "[estacion {}] Error cobrando robo para bici {}: {}",
                    self.id.0, bici_id.0, e
                ),
            }
        }
    }
}

impl Handler<MsgActualizacionZona> for EstacionActor {
    type Result = ();

    fn handle(&mut self, msg: MsgActualizacionZona, _ctx: &mut Context<Self>) {
        self.vista_zona = msg.vista;
        println!(
            "[estacion {}] Vista de zona actualizada: {} estaciones",
            self.id.0,
            self.vista_zona.len()
        );
    }
}

impl Handler<MsgDrenaColaOffline> for EstacionActor {
    type Result = ();

    fn handle(&mut self, _msg: MsgDrenaColaOffline, _ctx: &mut Context<Self>) {
        if self.cola_offline.is_empty() {
            return;
        }
        println!(
            "[estacion {}] Drenando cola offline ({} pendientes)",
            self.id.0,
            self.cola_offline.len()
        );
        let pendientes = std::mem::take(&mut self.cola_offline);
        let mut pagos_offline = false;
        let mut restantes: Vec<OperacionPendiente> = Vec::new();

        for op in pendientes {
            if pagos_offline {
                restantes.push(op);
                continue;
            }

            // Clone the tipo so we can match on owned values and push `op` to restantes if needed.
            let tipo = op.tipo.clone();
            match tipo {
                TipoOperacionPendiente::PreAutorizacion {
                    txn_id,
                    bici_id,
                    usuario_id,
                    tarjeta,
                    monto_seguridad,
                    timestamp,
                } => match pagos_client::flujo_2pc_alquiler(
                    self.addr_pagos,
                    txn_id.clone(),
                    bici_id.clone(),
                    tarjeta,
                    self.id.clone(),
                    monto_seguridad,
                    self.timeout_2pc_secs,
                ) {
                    Ok(_) => {
                        println!(
                            "[estacion {}] Pre-auth offline completada para bici {}",
                            self.id.0, bici_id.0
                        );
                        match self.rol.clone() {
                            RolZona::Lider { .. } => {
                                self.bicis_en_viaje.insert(
                                    bici_id.clone(),
                                    BiciEnViaje {
                                        bici_id: bici_id.clone(),
                                        usuario_id,
                                        txn_id,
                                        estacion_origen: self.id.clone(),
                                        timestamp_salida: timestamp,
                                        estado: EstadoBiciEnViaje::EnViaje,
                                        timeout_alerta: self.timeout_alerta,
                                        timeout_robo: self.timeout_robo,
                                    },
                                );
                                let resumen = ResumenEstacion {
                                    bicis_disponibles: self.bicis_disponibles(),
                                    slots_libres: self.slots_libres(),
                                };
                                self.vista_zona.insert(self.id.clone(), resumen);
                                self.guardar_bicis();
                            }
                            RolZona::Seguidor { lider_addr, .. } => {
                                let _ = ring_client::enviar_al_lider(
                                    lider_addr,
                                    &MensajeAlLider::BiciSalio {
                                        bici_id,
                                        usuario_id,
                                        txn_id,
                                        timestamp,
                                        estacion_id: self.id.clone(),
                                    },
                                );
                            }
                            _ => {}
                        }
                    }
                    Err(ref e) if e == "pagos_no_disponible" => {
                        pagos_offline = true;
                        restantes.push(op);
                    }
                    Err(e) => eprintln!(
                        "[estacion {}] Pre-auth offline falló permanentemente: {}",
                        self.id.0, e
                    ),
                },
                TipoOperacionPendiente::Devolucion { bici_id, .. } => {
                    match pagos_client::flujo_2pc_devolucion(
                        self.addr_pagos,
                        bici_id.clone(),
                        self.id.clone(),
                        self.timeout_2pc_secs,
                    ) {
                        Ok((_, txn_id)) => {
                            println!(
                                "[estacion {}] Devolución offline completada para bici {}",
                                self.id.0, bici_id.0
                            );
                            let resumen = ResumenEstacion {
                                bicis_disponibles: self.bicis_disponibles(),
                                slots_libres: self.slots_libres(),
                            };
                            match self.rol.clone() {
                                RolZona::Lider { .. } => {
                                    self.bicis_en_viaje.remove(&bici_id);
                                    self.vista_zona.insert(self.id.clone(), resumen);
                                    self.guardar_bicis();
                                }
                                RolZona::Seguidor { lider_addr, .. } => {
                                    let _ = ring_client::enviar_al_lider(
                                        lider_addr,
                                        &MensajeAlLider::BiciDevuelta { bici_id, txn_id },
                                    );
                                    let _ = ring_client::enviar_al_lider(
                                        lider_addr,
                                        &MensajeAlLider::ActualizacionLocal {
                                            estacion_id: self.id.clone(),
                                            resumen,
                                        },
                                    );
                                }
                                _ => {}
                            }
                        }
                        Err(ref e) if e == "pagos_no_disponible" => {
                            pagos_offline = true;
                            restantes.push(op);
                        }
                        Err(e) => eprintln!(
                            "[estacion {}] Devolución offline falló permanentemente: {}",
                            self.id.0, e
                        ),
                    }
                }
            }
        }

        self.cola_offline = restantes;
        self.guardar_cola();
    }
}
