use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use actix::{Actor, AsyncContext, Context};

use common::bici_en_viaje::BiciEnViaje;
use common::bici_id::BiciId;
use common::config::{ConfigEstacion, ConfigZona};
use common::estacion_id::EstacionId;
use common::estacion_info::EstacionInfo;
use common::mensajes_pagos::{EntradaDeEstacion, SalidaAEstacion};
use common::operacion_pendiente::OperacionPendiente;
use common::resumen_estacion::ResumenEstacion;

use crate::estado_slot::EstadoSlot;
use crate::log_2pc::{self, EntradaLog};
use crate::messages_ring::{
    MsgDrenaColaOffline, MsgEnviarHeartbeats, MsgTickRobo, MsgTimeoutHeartbeat,
};
use crate::pagos_client;
use crate::persistencia;
use crate::rol_zona::RolZona;
use crate::slot::Slot;

pub struct EstacionActor {
    pub id: EstacionId,
    pub zona_id: String,
    pub ubicacion: (f64, f64),
    pub slots: Vec<Slot>,
    pub rol: RolZona,
    /// Sucesor en el anillo de zona para el algoritmo Ring.
    pub sucesor: Option<SocketAddr>,
    /// Lista ordenada de estaciones de la zona, leída del JSON de configuración.
    pub anillo_zona: Vec<EstacionInfo>,
    /// Vista de disponibilidad de la zona, mantenida y propagada por el líder.
    pub vista_zona: HashMap<EstacionId, ResumenEstacion>,
    pub addr_pagos: SocketAddr,
    /// Monto fijo congelado en la tarjeta al alquilar (del JSON de config).
    pub monto_seguridad: f64,
    pub cola_offline: Vec<OperacionPendiente>,
    /// Timestamp del último heartbeat recibido del líder. `None` si nunca se recibió.
    pub ultimo_heartbeat: Option<std::time::Instant>,
    /// Intervalo de heartbeat en segundos, leído del JSON de configuración.
    pub timeout_heartbeat_secs: u64,
    /// Bicis actualmente en viaje (solo relevante cuando el rol es Lider).
    pub bicis_en_viaje: HashMap<BiciId, BiciEnViaje>,
    /// Tiempo sin devolución antes de marcar la bici como sospechosa (sin cobrar).
    pub timeout_alerta: Duration,
    /// Tiempo sin devolución antes de confirmar robo y cobrar monto_seguridad.
    pub timeout_robo: Duration,
    /// Intervalo del timer de detección de robo.
    pub tick_robo: Duration,
    /// Timeout en segundos esperando respuesta de Pagos durante el 2PC.
    pub timeout_2pc_secs: u64,
}

impl EstacionActor {
    /// Construye el actor a partir de la información de topología.
    ///
    /// Todos los slots arrancan en estado `Ocupado`: los IDs de bici se
    /// generan como `"B-{estacion_id}-{slot_index}"` (ej. `"B-1-0"`).
    /// La estación con el mayor ID de la zona arranca directamente como líder.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        info: &ConfigEstacion,
        zona: &ConfigZona,
        addr_pagos: SocketAddr,
        monto_seguridad: f64,
        timeout_heartbeat_secs: u64,
        timeout_alerta_horas: u64,
        timeout_robo_horas: u64,
        tick_robo_mins: u64,
        timeout_2pc_secs: u64,
    ) -> Self {
        let slots = (0..info.slots)
            .map(|i| Slot {
                id: common::slot_id::SlotId(i),
                estado: EstadoSlot::Ocupado {
                    bici_id: BiciId(format!("B-{}-{}", info.id.0, i)),
                },
            })
            .collect();

        let max_id = zona
            .estaciones
            .iter()
            .map(|e| e.id.0)
            .max()
            .unwrap_or(info.id.0);

        let rol = if info.id.0 == max_id {
            RolZona::Lider {
                seguidores: zona
                    .estaciones
                    .iter()
                    .filter(|e| e.id.0 != info.id.0)
                    .map(|e| e.id.clone())
                    .collect(),
            }
        } else {
            let lider = zona
                .estaciones
                .iter()
                .find(|e| e.id.0 == max_id)
                .expect("líder no encontrado en la zona");
            RolZona::Seguidor {
                lider_id: lider.id.clone(),
                lider_addr: lider.addr,
            }
        };

        // El sucesor en el anillo es la siguiente estación en la lista (circular).
        let pos = zona
            .estaciones
            .iter()
            .position(|e| e.id.0 == info.id.0)
            .unwrap_or(0);
        let sucesor_info = &zona.estaciones[(pos + 1) % zona.estaciones.len()];
        let sucesor = if zona.estaciones.len() > 1 {
            Some(sucesor_info.addr)
        } else {
            None
        };

        let anillo_zona = zona
            .estaciones
            .iter()
            .map(|e| EstacionInfo {
                id: e.id.clone(),
                addr: e.addr,
                ubicacion: e.ubicacion,
            })
            .collect();

        let ultimo_heartbeat = if matches!(rol, RolZona::Seguidor { .. }) {
            Some(std::time::Instant::now())
        } else {
            None
        };

        Self {
            id: info.id.clone(),
            zona_id: zona.zona_id.clone(),
            ubicacion: info.ubicacion,
            slots,
            rol,
            sucesor,
            anillo_zona,
            vista_zona: HashMap::new(),
            addr_pagos,
            monto_seguridad,
            cola_offline: Vec::new(),
            ultimo_heartbeat,
            timeout_heartbeat_secs,
            bicis_en_viaje: HashMap::new(),
            timeout_alerta: Duration::from_secs(timeout_alerta_horas * 3600),
            timeout_robo: Duration::from_secs(timeout_robo_horas * 3600),
            tick_robo: Duration::from_secs(tick_robo_mins * 60),
            timeout_2pc_secs,
        }
    }

    /// Cantidad de bicis disponibles para alquilar en esta estación.
    pub fn bicis_disponibles(&self) -> u32 {
        self.slots
            .iter()
            .filter(|s| matches!(s.estado, EstadoSlot::Ocupado { .. }))
            .count() as u32
    }

    /// Cantidad de slots libres para recibir una devolución en esta estación.
    pub fn slots_libres(&self) -> u32 {
        self.slots
            .iter()
            .filter(|s| matches!(s.estado, EstadoSlot::Libre))
            .count() as u32
    }

    /// Persiste `cola_offline` en disco.
    pub fn guardar_cola(&self) {
        persistencia::guardar_cola_offline(&self.id, &self.cola_offline);
    }

    /// Persiste `bicis_en_viaje` en disco (solo cuando el actor es líder).
    pub fn guardar_bicis(&self) {
        if matches!(self.rol, RolZona::Lider { .. }) {
            persistencia::guardar_bicis_en_viaje(&self.id, &self.bicis_en_viaje);
        }
    }

    /// Recovery 2PC: al arrancar, detecta transacciones con READY sin COMMIT/ABORT
    /// y consulta a Pagos para resolverlas.
    pub fn recovery_2pc(&mut self) {
        let log = log_2pc::leer_log(&self.id);
        let pendientes = log_2pc::txns_sin_resolver(&log);

        if pendientes.is_empty() {
            return;
        }

        println!(
            "[estacion {}] Recovery 2PC: {} transacciones con READY sin resolución",
            self.id.0,
            pendientes.len()
        );

        for (txn_id, bici_id_opt) in pendientes {
            let bici_id = match bici_id_opt {
                Some(b) => b,
                None => {
                    eprintln!(
                        "[estacion {}] Recovery: txn {} sin bici_id en log, registrando ABORT",
                        self.id.0, txn_id.0
                    );
                    log_2pc::escribir_entrada(&self.id, &EntradaLog::Abort { txn_id });
                    continue;
                }
            };

            match pagos_client::enviar_a_pagos(
                self.addr_pagos,
                &EntradaDeEstacion::ConsultarTransaccion {
                    bici_id: bici_id.clone(),
                },
                self.timeout_2pc_secs,
            ) {
                Ok(SalidaAEstacion::RespuestaConsulta {
                    txn_id: Some(ref found_txn),
                    ..
                }) if *found_txn == txn_id => {
                    println!(
                        "[estacion {}] Recovery: txn {} activa en Pagos → COMMIT",
                        self.id.0, txn_id.0
                    );
                    log_2pc::escribir_entrada(
                        &self.id,
                        &EntradaLog::Commit {
                            txn_id: txn_id.clone(),
                            monto: 0.0,
                        },
                    );
                    // Completar el protocolo enviando Finished.
                    let _ = pagos_client::enviar_a_pagos(
                        self.addr_pagos,
                        &EntradaDeEstacion::Finished { txn_id },
                        self.timeout_2pc_secs,
                    );
                }
                Ok(_) => {
                    println!(
                        "[estacion {}] Recovery: txn {} no encontrada en Pagos → ABORT",
                        self.id.0, txn_id.0
                    );
                    log_2pc::escribir_entrada(&self.id, &EntradaLog::Abort { txn_id });
                }
                Err(e) => {
                    eprintln!(
                        "[estacion {}] Recovery: Pagos no disponible para txn {}: {}",
                        self.id.0, txn_id.0, e
                    );
                }
            }
        }
    }
}

impl Actor for EstacionActor {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!(
            "[estacion {}] Actor iniciado — zona: {}, ubicacion: ({:.4}, {:.4}), slots: {}, bicis: {}",
            self.id.0,
            self.zona_id,
            self.ubicacion.0,
            self.ubicacion.1,
            self.slots.len(),
            self.bicis_disponibles(),
        );
        match &self.rol {
            RolZona::Lider { seguidores } => println!(
                "[estacion {}] Rol: líder — seguidores: {:?}",
                self.id.0, seguidores
            ),
            RolZona::Seguidor {
                lider_id,
                lider_addr,
            } => println!(
                "[estacion {}] Rol: seguidor — líder {} en {}",
                self.id.0, lider_id.0, lider_addr
            ),
            RolZona::EnEleccion => println!("[estacion {}] Rol: en elección", self.id.0),
        }
        if let Some(suc) = self.sucesor {
            println!(
                "[estacion {}] Sucesor en el anillo: {} ({} nodos en zona)",
                self.id.0,
                suc,
                self.anillo_zona.len(),
            );
        }

        // Cargar cola_offline desde disco (operaciones pendientes de sesiones anteriores).
        let cola_persistida = persistencia::cargar_cola_offline(&self.id);
        if !cola_persistida.is_empty() {
            println!(
                "[estacion {}] Cola offline cargada desde disco: {} operaciones",
                self.id.0,
                cola_persistida.len()
            );
            self.cola_offline = cola_persistida;
        }

        // Si arranca como líder, intentar cargar bicis_en_viaje desde disco.
        if matches!(self.rol, RolZona::Lider { .. }) {
            if let Some(bicis) = persistencia::cargar_bicis_en_viaje(&self.id) {
                println!(
                    "[estacion {}] Bicis en viaje cargadas desde disco al arrancar: {}",
                    self.id.0,
                    bicis.len()
                );
                self.bicis_en_viaje = bicis;
            }
        }

        // Recovery 2PC: resolver transacciones pendientes del WAL.
        self.recovery_2pc();

        // Timer del líder: enviar heartbeat a todos los seguidores periódicamente.
        ctx.run_interval(
            Duration::from_secs(self.timeout_heartbeat_secs),
            |_act, ctx| {
                ctx.notify(MsgEnviarHeartbeats);
            },
        );

        // Timer del seguidor: detectar que el líder cayó si no llega heartbeat a tiempo.
        ctx.run_interval(
            Duration::from_secs(self.timeout_heartbeat_secs * 3),
            |_act, ctx| {
                ctx.notify(MsgTimeoutHeartbeat);
            },
        );

        // Timer del líder: detectar bicis con timeout de alerta o robo.
        let tick_robo = self.tick_robo;
        ctx.run_interval(tick_robo, |_act, ctx| {
            ctx.notify(MsgTickRobo);
        });

        // Timer de retry de cola offline: intentar procesar operaciones encoladas.
        ctx.run_interval(Duration::from_secs(30), |_act, ctx| {
            ctx.notify(MsgDrenaColaOffline);
        });
    }
}
