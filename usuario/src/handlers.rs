use actix::{Context, Handler, MessageResult};
use common::mensajes_usuario::{MensajeAUsuario, MensajeDeUsuario};

use crate::alquiler_activo::AlquilerActivo;
use crate::mensajes::{ComandoObtenerEstado, ComandoUsuario, EstadoUsuario, RespuestaUsuario};
use crate::usuario_actor::UsuarioActor;

impl Handler<ComandoUsuario> for UsuarioActor {
    type Result = MessageResult<ComandoUsuario>;

    fn handle(&mut self, msg: ComandoUsuario, _ctx: &mut Context<Self>) -> Self::Result {
        let respuesta = match msg {
            ComandoUsuario::Consultar => self.handle_consultar(),
            ComandoUsuario::Alquilar { slot_id } => self.handle_alquilar(slot_id),
            ComandoUsuario::Devolver {
                estacion_id,
                slot_id,
            } => self.handle_devolver(estacion_id, slot_id),

            ComandoUsuario::Mover { lat, lon } => self.handle_mover(lat, lon),
        };

        MessageResult(respuesta)
    }
}

impl UsuarioActor {
    fn handle_consultar(&mut self) -> RespuestaUsuario {
        let estacion = match self.estacion_mas_cercana() {
            Some(e) => e.clone(),
            None => {
                return RespuestaUsuario::Error("No hay estaciones conocidas.".into());
            }
        };

        let msg = MensajeDeUsuario::ConsultaDisponibilidad {
            ubicacion: self.ubicacion,
        };

        match self.enviar_y_recibir(estacion.addr, &msg) {
            Some(MensajeAUsuario::RespuestaConsulta { vista_zona }) => {
                let ahora = std::time::SystemTime::now();

                for cache in &mut self.cache_estaciones {
                    if let Some(resumen) = vista_zona.get(&cache.estacion_id) {
                        cache.bicis_disponibles = resumen.bicis_disponibles;
                        cache.slots_libres = resumen.slots_libres;
                        cache.ultimo_update = ahora;
                    }
                }

                self.guardar_cache();
                RespuestaUsuario::RespuestaConsulta { vista_zona }
            }

            None => {
                let vista_zona = self
                    .cache_estaciones
                    .iter()
                    .map(|e| {
                        (
                            e.estacion_id.clone(),
                            common::resumen_estacion::ResumenEstacion {
                                bicis_disponibles: e.bicis_disponibles,
                                slots_libres: e.slots_libres,
                            },
                        )
                    })
                    .collect();

                RespuestaUsuario::RespuestaConsultaCache { vista_zona }
            }

            _ => RespuestaUsuario::Error("Respuesta inesperada del servidor.".into()),
        }
    }

    fn handle_alquilar(&mut self, slot_id: common::slot_id::SlotId) -> RespuestaUsuario {
        if self.bici_en_uso.is_some() {
            return RespuestaUsuario::Error("Ya tenés una bici en uso.".into());
        }

        let estacion = match self.estacion_mas_cercana() {
            Some(e) => e.clone(),
            None => {
                return RespuestaUsuario::Error("No hay estaciones conocidas.".into());
            }
        };

        let mensaje = MensajeDeUsuario::LlegaUsuario {
            usuario_id: self.id.clone(),
            slot_id,
            tarjeta: self.tarjeta.clone(),
        };

        match self.enviar_y_recibir(estacion.addr, &mensaje) {
            Some(MensajeAUsuario::RespuestaAlquiler {
                ok: true,
                bici_id: Some(bici_id),
                ..
            }) => {
                let bici_id_string = bici_id.0.clone();

                self.bici_en_uso = Some(AlquilerActivo {
                    bici_id,
                    timestamp_inicio: std::time::SystemTime::now(),
                    estacion_origen: estacion.estacion_id,
                });

                RespuestaUsuario::RespuestaAlquiler {
                    bici_id: bici_id_string,
                }
            }

            Some(MensajeAUsuario::RespuestaAlquiler {
                ok: false, error, ..
            }) => RespuestaUsuario::Error(error.unwrap_or_else(|| "Alquiler rechazado".into())),

            None => RespuestaUsuario::Error("Sin conexión. El alquiler no pudo procesarse.".into()),

            _ => RespuestaUsuario::Error("Respuesta inesperada del servidor.".into()),
        }
    }

    fn handle_devolver(
        &mut self,
        estacion_id: common::estacion_id::EstacionId,
        slot_id: common::slot_id::SlotId,
    ) -> RespuestaUsuario {
        let alquiler = match self.bici_en_uso.take() {
            Some(a) => a,
            None => {
                return RespuestaUsuario::Error("No tenés ninguna bici en uso.".into());
            }
        };

        let estacion = match self
            .cache_estaciones
            .iter()
            .find(|e| e.estacion_id == estacion_id)
        {
            Some(e) => e.clone(),
            None => {
                self.bici_en_uso = Some(alquiler);

                return RespuestaUsuario::Error(format!(
                    "Estación {:?} no encontrada.",
                    estacion_id
                ));
            }
        };

        let mensaje = MensajeDeUsuario::DevolverBici {
            usuario_id: self.id.clone(),
            bici_id: alquiler.bici_id.clone(),
            slot_id,
            timestamp_salida: alquiler.timestamp_inicio,
        };

        match self.enviar_y_recibir(estacion.addr, &mensaje) {
            Some(MensajeAUsuario::RespuestaDevolucion {
                ok: true, monto, ..
            }) => RespuestaUsuario::RespuestaDevolucion {
                monto: monto.unwrap_or(0.0),
            },

            Some(MensajeAUsuario::RespuestaDevolucion {
                ok: false, error, ..
            }) => {
                self.bici_en_uso = Some(alquiler);

                RespuestaUsuario::Error(error.unwrap_or_default())
            }

            None => {
                self.bici_en_uso = Some(alquiler);

                RespuestaUsuario::Error("Sin conexión. La devolución no pudo procesarse.".into())
            }

            _ => {
                self.bici_en_uso = Some(alquiler);

                RespuestaUsuario::Error("Respuesta inesperada del servidor.".into())
            }
        }
    }

    fn handle_mover(&mut self, lat: f64, lon: f64) -> RespuestaUsuario {
        self.ubicacion = (lat, lon);

        RespuestaUsuario::RespuestaMover { lat, lon }
    }
}

impl Handler<ComandoObtenerEstado> for UsuarioActor {
    type Result = MessageResult<ComandoObtenerEstado>;
    fn handle(&mut self, _msg: ComandoObtenerEstado, _ctx: &mut Context<Self>) -> Self::Result {
        MessageResult(EstadoUsuario {
            ubicacion: self.ubicacion,
            bici_en_uso: self.bici_en_uso.as_ref().map(|a| a.bici_id.0.clone()),
        })
    }
}
